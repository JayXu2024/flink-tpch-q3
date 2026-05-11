#!/usr/bin/env python3
"""Q3FinalResult — Python version (ground truth)."""
from datetime import date
from collections import defaultdict

ORDERDATE_BEFORE = (date(1995, 3, 13) - date(1970, 1, 1)).days
SHIPDATE_AFTER = ORDERDATE_BEFORE

customerAlive = {}
pendingOrders = defaultdict(list)  # custKey -> [Order]
orderState = {}                     # orderKey -> (isInsert, orderDate, shipPri)
pendingLiBuffer = defaultdict(list) # orderKey -> [(sign, revenue)]
finalRevenue = defaultdict(float)
finalMetadata = {}

def _drain(orderKey, orderDate, shipPri):
    pending = pendingLiBuffer.pop(orderKey, [])
    total = finalRevenue[orderKey]
    for sign, rev in pending:
        total += sign * rev
    finalRevenue[orderKey] = total
    if orderKey not in finalMetadata:
        finalMetadata[orderKey] = (orderDate, shipPri)

lines = open('input_data_all.csv').readlines()
for raw in lines:
    line = raw.strip()
    if not line or len(line) < 4:
        continue
    sign = line[0]
    is_insert = (sign == '+')
    if sign not in ('+', '-'):
        continue

    bar = line.index('|')
    header = line[1:bar]
    rest = line[bar + 1:]
    tokens = [t for t in rest.split('|') if t != '']  # same as Java splitTokens

    if header.startswith('CU'):
        try:
            custKey = int(header[2:])
        except:
            continue
        if len(tokens) <= 5:
            continue
        if tokens[5] != 'AUTOMOBILE':
            continue

        if is_insert:
            customerAlive[custKey] = True
            pending = pendingOrders.get(custKey)
            if pending:
                for o in pending:
                    if o['od'] < ORDERDATE_BEFORE:
                        orderState[o['ok']] = (True, o['od'], o['sp'])
                        _drain(o['ok'], o['od'], o['sp'])
                pending.clear()
        else:
            customerAlive[custKey] = False

    elif header.startswith('OR'):
        try:
            orderKey = int(header[2:])
            custKey = int(tokens[0])
            orderDate = (date.fromisoformat(tokens[3]) - date(1970, 1, 1)).days
            shipPri = int(tokens[6])
        except:
            continue
        if not (orderDate < ORDERDATE_BEFORE):
            continue

        if customerAlive.get(custKey):
            orderState[orderKey] = (is_insert, orderDate, shipPri)
            if is_insert:
                _drain(orderKey, orderDate, shipPri)
            else:
                finalRevenue[orderKey] = 0.0
                finalMetadata.pop(orderKey, None)
                orderState.pop(orderKey, None)
                pendingLiBuffer.pop(orderKey, None)
        else:
            pendingOrders[custKey].append({'is': is_insert, 'ok': orderKey,
                                           'ck': custKey, 'od': orderDate, 'sp': shipPri})

    elif header.startswith('LI'):
        try:
            orderKey = int(tokens[0])
            ep = float(tokens[5])
            disc = float(tokens[6])
            shipDate = (date.fromisoformat(tokens[10]) - date(1970, 1, 1)).days
        except:
            continue
        if not (shipDate > SHIPDATE_AFTER):
            continue

        revenue = ep * (1.0 - disc)
        vo = orderState.get(orderKey)
        if vo is not None:
            if is_insert:
                finalRevenue[orderKey] += revenue
            else:
                finalRevenue[orderKey] = 0.0
            finalMetadata.setdefault(orderKey, (vo[1], vo[2]))
        else:
            pendingLiBuffer[orderKey].append((1.0 if is_insert else -1.0, revenue))

# Build output
output = []
for k, v in finalRevenue.items():
    if v <= 0.001:
        continue
    meta = finalMetadata.get(k)
    if meta is None:
        continue
    d = date(1970, 1, 1).toordinal() + meta[0]
    output.append((k, date.fromordinal(d).isoformat(), meta[1], v))

output.sort(key=lambda x: (-x[3], x[1]))

with open('q3_result_expected.csv', 'w') as f:
    for o in output:
        f.write(f"{o[0]}|{o[1]}|{o[2]}|{o[3]:.2f}\n")

print(f"Expected: {len(output)} rows, top order 18210 rev={finalRevenue[18210]:.4f}")
print(f"Order 9473 rev={finalRevenue[9473]:.4f}")