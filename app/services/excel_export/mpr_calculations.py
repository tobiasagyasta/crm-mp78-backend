MPR_STANDARD_NET_RATE = 0.92
MPR_GRAB_MANAGEMENT_COMMISSION_RATE = 1 - MPR_STANDARD_NET_RATE
MPR_QRIS_OVO_NET_RATE = 0.98
MPR_SHOPEE_NET_RATE = 0.92
MPR_TIKTOK_NET_RATE = 0.95
MANAGEMENT_COMMISSION_RATE = 0.01
NON_MPR_GRAB_COMMISSION_RATE = MANAGEMENT_COMMISSION_RATE
MP78_GRAB_COMMISSION_RATE = 1 / 74
MONTHLY_GOJEK_COMMISSION_RATE = MANAGEMENT_COMMISSION_RATE
TIKTOK_MANAGEMENT_COMMISSION_RATE = 0.05
QPON_COMMISSION_RATE = 0.01
ENABLE_MPR_QRIS_OVO_COMMISSION = False
ENABLE_MP78_MANAGEMENT_AC = True
ENABLE_SHOPEE_COMMISSION = True
ENABLE_CLOSING_TIKTOK_SETTLEMENT_SHIFT = True
MPR_BRANDS = ("MPR", "MPR Mandiri", "MPR Non MP78")
FOOD_PAYMENT_SPLIT_OUTLET_CODES = frozenset({
    'MARTABAK 777 SINAR BULAN BTR_1',
    'SUNTER__1',
})


def is_mpr_brand(brand):
    return (brand or '').strip() in MPR_BRANDS


def uses_food_payment_split(outlet):
    return (getattr(outlet, 'outlet_code', None) or '').strip() in FOOD_PAYMENT_SPLIT_OUTLET_CODES


def is_mp78_brand(brand):
    return (brand or '').strip().upper() == 'MP78'


def non_mpr_grab_rate(brand):
    return MP78_GRAB_COMMISSION_RATE if is_mp78_brand(brand) else NON_MPR_GRAB_COMMISSION_RATE


def tiktok_commission_rate_for_brand(brand):
    if is_mpr_brand(brand):
        return 1 - MPR_TIKTOK_NET_RATE
    if is_mp78_brand(brand):
        return TIKTOK_MANAGEMENT_COMMISSION_RATE

    return TIKTOK_MANAGEMENT_COMMISSION_RATE


def tiktok_net_ac_value_for_brand(totals, brand):
    net = totals.get('Tiktok_Net', 0)
    return net - (net * tiktok_commission_rate_for_brand(brand))

def value_with_mutation_fallback(totals, mutation_key, net_key):
    return totals.get(mutation_key) or totals.get(net_key, 0)


def shopee_sheet_value(totals, platform, brand):
    value = value_with_mutation_fallback(totals, f'{platform}_Mutation', f'{platform}_Net')
    if not ENABLE_SHOPEE_COMMISSION or not is_mpr_brand(brand):
        return value
    return value * MPR_SHOPEE_NET_RATE


def rated_value(value, is_mpr, rate):
    if is_mpr:
        return value * rate

    return value


def mpr_qris_ovo_net_rate():
    if ENABLE_MPR_QRIS_OVO_COMMISSION:
        return MPR_QRIS_OVO_NET_RATE

    return 1


def mpr_qris_ovo_commission_rate():
    return 1 - mpr_qris_ovo_net_rate()


def mpr_gojek_grab_qris_ovo_net_rate():
    return 1


def mpr_gojek_grab_qris_ovo_commission_rate():
    return 1 - mpr_gojek_grab_qris_ovo_net_rate()


def mpr_after_commission_value(value):
    return value * MPR_STANDARD_NET_RATE


def gofood_value(totals, is_mpr=False):
    gofood = totals.get('Gojek_Net', 0) - totals.get('Gojek_QRIS', 0)
    return rated_value(gofood, is_mpr, MPR_STANDARD_NET_RATE)


def gojek_qris_value(totals, is_mpr=False):
    return rated_value(
        totals.get('Gojek_QRIS', 0),
        is_mpr,
        mpr_gojek_grab_qris_ovo_net_rate()
    )


def gojek_net_value(totals, is_mpr=False):
    if is_mpr:
        return gofood_value(totals, is_mpr=True) + gojek_qris_value(totals, is_mpr=True)

    return totals.get('Gojek_Net', 0)


def gojek_net_ac_value(totals):
    return value_with_mutation_fallback(totals, 'Gojek_Mutation', 'Gojek_Net') * MPR_STANDARD_NET_RATE


def grabfood_value(totals, is_mpr=False):
    grabfood = totals.get('Grab_Net', 0) - totals.get('GrabOVO_Net', 0)
    return rated_value(grabfood, is_mpr, MPR_STANDARD_NET_RATE)


def grab_ovo_value(totals, is_mpr=False):
    return rated_value(
        totals.get('GrabOVO_Net', 0),
        is_mpr,
        mpr_gojek_grab_qris_ovo_net_rate()
    )


def grab_net_value(totals, is_mpr=False):
    if is_mpr:
        return grabfood_value(totals, is_mpr=True) + grab_ovo_value(totals, is_mpr=True)

    return totals.get('Grab_Net', 0)

def tiktok_net_ac_value(totals, is_mpr=False, commission_rate=None):
    net = totals.get('Tiktok_Net', 0)
    if is_mpr:
        commission_rate = 1 - MPR_TIKTOK_NET_RATE
    elif commission_rate is None:
        commission_rate = TIKTOK_MANAGEMENT_COMMISSION_RATE

    return net - (net * commission_rate)


def grab_income(totals):
    if 'Grab_Income' in totals:
        return totals['Grab_Income']
    payout = totals.get('Grab_Disbursement')
    return payout if payout is not None else totals.get('Grab_Net')


def grabfood_payout(totals):
    payout = grab_income(totals)
    if payout is None:
        return None
    return payout - totals.get('GrabOVO_Net', 0)


def grab_payout_commission(totals, rate=MPR_GRAB_MANAGEMENT_COMMISSION_RATE):
    food = grabfood_payout(totals)
    return None if food is None else food * rate


def grab_payout_after_commission(totals, rate):
    payout = grab_income(totals)
    return None if payout is None else payout - payout * rate


def grab_net_ac_value(totals, rate=MPR_GRAB_MANAGEMENT_COMMISSION_RATE):
    payout = grab_income(totals)
    return None if payout is None else payout - grab_payout_commission(totals, rate)


def shopee_net_value(totals, is_mpr=False):
    return rated_value(
        totals.get('Shopee_Net', 0),
        is_mpr,
        MPR_SHOPEE_NET_RATE
    )


def shopee_net_ac_value(totals):
    return value_with_mutation_fallback(totals, 'Shopee_Mutation', 'Shopee_Net') * MPR_SHOPEE_NET_RATE


def shopeepay_net_value(totals, is_mpr=False):
    return rated_value(
        totals.get('ShopeePay_Net', 0),
        is_mpr,
        mpr_qris_ovo_net_rate()
    )


def shopeepay_net_ac_value(totals):
    return value_with_mutation_fallback(totals, 'ShopeePay_Mutation', 'ShopeePay_Net') * MPR_STANDARD_NET_RATE


def standard_net_ac_value(totals, net_key):
    return totals.get(net_key, 0) * MPR_STANDARD_NET_RATE


def management_net_ac_value(totals, net_key, mutation_key=None, commission_rate=MANAGEMENT_COMMISSION_RATE):
    net = value_with_mutation_fallback(totals, mutation_key, net_key) if mutation_key else totals.get(net_key, 0)
    return net - (net * commission_rate)


def net_after_commission_value(totals, net_key, commission_rate):
    net = totals.get(net_key, 0)
    return net - (net * commission_rate)


def qpon_net_ac_value(totals, net_key='Qpon_Net'):
    net = totals.get(net_key, 0)
    return net - (net * QPON_COMMISSION_RATE)


def mp78_ac_value_for_header(totals, header):
    if header == 'Gojek_Mutation':
        return management_net_ac_value(totals, 'Gojek_Net', 'Gojek_Mutation')
    if header == 'Grab_Net':
        return grab_payout_after_commission(totals, MP78_GRAB_COMMISSION_RATE)
    if header == 'Shopee_Net':
        return management_net_ac_value(totals, 'Shopee_Net', 'Shopee_Mutation')
    if header == 'ShopeePay_Net':
        return management_net_ac_value(totals, 'ShopeePay_Net', 'ShopeePay_Mutation')
    if header == 'Tiktok_Net':
        return tiktok_net_ac_value(totals, commission_rate=TIKTOK_MANAGEMENT_COMMISSION_RATE)

    return None


def mpr_ac_value_for_header(totals, header):
    if header == 'Gojek_Mutation':
        return gojek_net_ac_value(totals)
    if header == 'Grab_Net':
        return grab_net_ac_value(totals)
    if header == 'Shopee_Net':
        return shopee_net_ac_value(totals)
    if header == 'ShopeePay_Net':
        return shopeepay_net_ac_value(totals)
    if header == 'Tiktok_Net':
        return tiktok_net_ac_value(totals, is_mpr=True)

    return None
