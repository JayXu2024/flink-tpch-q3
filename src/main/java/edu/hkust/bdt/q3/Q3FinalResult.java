package edu.hkust.bdt.q3;

import java.io.*;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;

/**
 * Q3FinalResult: offline simulation of the full Flink CU→OR→LI pipeline.
 *
 * Flink pipeline:
 *   CU[INSERT, AUTOMOTILE]  → mark customer alive, drain pending orders
 *   CU[DELETE]              → mark customer dead, drain pending orders
 *   OR[INSERT, alive, date<1995-03-13] → activate order, drain buffered LIs
 *   OR[DELETE, active]      → deactivate order
 *   OR[INSERT, not-alive]   → buffer in pendingOrders[custKey]
 *   LI[INSERT, shipdate>1995-03-13] + order active → accumulate revenue
 *   LI[INSERT, shipdate>1995-03-13] + NO order      → buffer in pendingLiBuffer[orderKey]
 *   LI[DELETE, shipdate>...] → if order active revenue=0, else subtract from buffer
 *
 * Output: one row per orderKey with final SUM(revenue), revenue>0 only,
 * sorted by revenue DESC, o_orderdate ASC (TPC-H Q3 semantics).
 */
public class Q3FinalResult {

    private static final long ORDERDATE_BEFORE = LocalDate.parse("1995-03-13").toEpochDay();
    private static final long SHIPDATE_AFTER   = LocalDate.parse("1995-03-13").toEpochDay();

    public static void main(String[] args) throws Exception {
        String inputPath = args[0];
        String outputPath = args[1];

        Map<Long, Boolean> customerAlive = new HashMap<>();
        Map<Long, List<OrderRecord>> pendingOrders = new HashMap<>();
        Map<Long, OrderMeta> activeOrders = new LinkedHashMap<>();
        Map<Long, List<double[]>> pendingLiBuffer = new HashMap<>();
        Map<Long, Double> finalRevenue = new LinkedHashMap<>();
        Map<Long, OrderMeta> finalMetadata = new LinkedHashMap<>();

        List<String> allLines = Files.readAllLines(Paths.get(inputPath));

        for (String rawLine : allLines) {
            String line = rawLine.trim();
            if (line.isEmpty() || line.length() < 4) continue;

            char sign = line.charAt(0);
            boolean isInsert = (sign == '+');
            if (sign != '+' && sign != '-') continue;

            int bar = line.indexOf('|');
            if (bar < 0) continue;

            String header = line.substring(1, bar);
            String rest = line.substring(bar + 1);
            String[] tokens = splitTokens(rest);

            if (header.startsWith("CU")) {
                long custKey = parseKey(header, "CU");
                if (custKey < 0 || tokens.length <= 5) continue;
                if (!"AUTOMOBILE".equals(tokens[5])) continue;

                if (isInsert) {
                    customerAlive.put(custKey, true);
                    List<OrderRecord> pending = pendingOrders.get(custKey);
                    if (pending != null) {
                        for (OrderRecord o : pending) {
                            if (o.orderDate < ORDERDATE_BEFORE) {
                                activateOrder(o.orderKey, o.orderDate, o.shipPriority,
                                              activeOrders, pendingLiBuffer, finalRevenue, finalMetadata);
                            }
                        }
                        pending.clear();
                    }
                } else {
                    customerAlive.put(custKey, false);
                    List<OrderRecord> pending = pendingOrders.get(custKey);
                    if (pending != null) {
                        for (OrderRecord o : pending) {
                            if (o.orderDate < ORDERDATE_BEFORE) {
                                activateOrder(o.orderKey, o.orderDate, o.shipPriority,
                                              activeOrders, pendingLiBuffer, finalRevenue, finalMetadata);
                            }
                        }
                        pending.clear();
                    }
                    pendingOrders.put(custKey, new ArrayList<>());
                }

            } else if (header.startsWith("OR")) {
                long orderKey = parseKey(header, "OR");
                if (orderKey < 0 || tokens.length <= 6) continue;

                long custKey, orderDate;
                int shipPri;
                try {
                    custKey = Long.parseLong(tokens[0]);
                    orderDate = LocalDate.parse(tokens[3]).toEpochDay();
                    shipPri = Integer.parseInt(tokens[6]);
                } catch (Exception e) { continue; }

                if (!(orderDate < ORDERDATE_BEFORE)) continue;

                if (Boolean.TRUE.equals(customerAlive.get(custKey))) {
                    activateOrder(orderKey, orderDate, shipPri, activeOrders,
                                  pendingLiBuffer, finalRevenue, finalMetadata);
                } else {
                    pendingOrders.computeIfAbsent(custKey, k -> new ArrayList<>())
                        .add(new OrderRecord(isInsert, orderKey, custKey, orderDate, shipPri));
                }

            } else if (header.startsWith("LI")) {
                long liKey = parseKey(header, "LI");
                if (liKey < 0 || tokens.length < 11) continue;

                long orderKey;
                double ep, disc, shipDate;
                try {
                    orderKey = Long.parseLong(tokens[0]);
                    ep = Double.parseDouble(tokens[5]);
                    disc = Double.parseDouble(tokens[6]);
                    shipDate = LocalDate.parse(tokens[10]).toEpochDay();
                } catch (Exception e) { continue; }

                if (!(shipDate > SHIPDATE_AFTER)) continue;

                double revenue = ep * (1.0 - disc);

                if (activeOrders.containsKey(orderKey)) {
                    if (isInsert) {
                        finalRevenue.put(orderKey, finalRevenue.getOrDefault(orderKey, 0.0) + revenue);
                    } else {
                        finalRevenue.put(orderKey, 0.0);
                    }
                    OrderMeta om = activeOrders.get(orderKey);
                    if (om != null) {
                        finalMetadata.putIfAbsent(orderKey, new OrderMeta(om.orderDate, om.shipPriority));
                    }
                } else {
                    pendingLiBuffer.computeIfAbsent(orderKey, k -> new ArrayList<>())
                        .add(new double[]{isInsert ? 1.0 : -1.0, revenue});
                }
            }
        }

        // Build output: revenue > 0 only, sorted revenue DESC, orderdate ASC
        List<String> outputLines = new ArrayList<>();

        // Count non-zero revenues
        int nonZeroTotal = 0;
        for (Double rev : finalRevenue.values()) {
            if (rev != null && rev > 0.0) nonZeroTotal++;
        }
        System.out.println("DEBUG: finalRevenue size=" + finalRevenue.size()
            + " non-zero count (rev > 0.0)=" + nonZeroTotal
            + " finalMetadata size=" + finalMetadata.size());

        // Print ALL non-zero revenues (threshold = 0.0)
        int printed = 0;
        for (Map.Entry<Long, Double> e : finalRevenue.entrySet()) {
            if (e.getValue() != null && e.getValue() > 0.0 && printed < 30) {
                OrderMeta m = finalMetadata.get(e.getKey());
                System.out.println("  non-zero: key=" + e.getKey() + " rev=" + e.getValue()
                    + " meta=" + (m != null ? m.orderDate + "," + m.shipPriority : "null"));
                printed++;
            }
        }
        System.out.println("DEBUG: printed " + printed + " non-zero entries, remaining=" + (nonZeroTotal - printed));

        for (Map.Entry<Long, Double> e : finalRevenue.entrySet()) {
            long orderKey = e.getKey();
            Double rev = e.getValue();
            if (rev == null || rev <= 0.0) continue;
            OrderMeta meta = finalMetadata.get(orderKey);
            if (meta == null) continue;
            LocalDate d = LocalDate.ofEpochDay(meta.orderDate);
            outputLines.add(String.format("%d|%s|%d|%.2f",
                orderKey, d.toString(), meta.shipPriority, rev));
        }

        outputLines.sort((a, b) -> {
            String[] pa = a.split("\\|");
            String[] pb = b.split("\\|");
            double ra = Double.parseDouble(pa[3]);
            double rb = Double.parseDouble(pb[3]);
            if (rb != ra) return Double.compare(rb, ra);
            return pa[1].compareTo(pb[1]);
        });

        Files.write(Paths.get(outputPath), outputLines);
        System.out.println("Q3 result: " + outputLines.size() + " rows written to " + outputPath);
    }

    private static void activateOrder(long orderKey, long orderDate, int shipPri,
                                     Map<Long, OrderMeta> activeOrders,
                                     Map<Long, List<double[]>> pendingLiBuffer,
                                     Map<Long, Double> finalRevenue,
                                     Map<Long, OrderMeta> finalMetadata) {
        // Drain all buffered LIs (LI-first path)
        List<double[]> buffered = pendingLiBuffer.remove(orderKey);
        if (buffered != null && !buffered.isEmpty()) {
            for (double[] p : buffered) {
                finalRevenue.put(orderKey, finalRevenue.getOrDefault(orderKey, 0.0) + p[0] * p[1]);
            }
        }
        activeOrders.put(orderKey, new OrderMeta(orderDate, shipPri));
        finalMetadata.putIfAbsent(orderKey, new OrderMeta(orderDate, shipPri));
    }

    private static long parseKey(String header, String prefix) {
        try { return Long.parseLong(header.substring(prefix.length())); } catch (Exception e) { return -1; }
    }

    private static String[] splitTokens(String rest) {
        String[] tokens = rest.split("\\|", -1);
        if (tokens.length > 0 && tokens[tokens.length - 1].isEmpty()) {
            String[] t = new String[tokens.length - 1];
            System.arraycopy(tokens, 0, t, 0, t.length);
            return t;
        }
        return tokens;
    }

    private static class OrderRecord {
        boolean isInsert;
        long orderKey, custKey, orderDate;
        int shipPriority;
        OrderRecord(boolean is, long ok, long ck, long od, int sp) {
            isInsert = is; orderKey = ok; custKey = ck; orderDate = od; shipPriority = sp;
        }
    }

    private static class OrderMeta {
        long orderDate;
        int shipPriority;
        OrderMeta(long od, int sp) { orderDate = od; shipPriority = sp; }
    }
}