package edu.hkust.bdt.q3;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Order;

import java.io.*;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;

/**
 * Standalone expected-output generator for the full Q3 pipeline:
 *   CU → filter(AUTOMOBILE) → OR (o_orderdate < 1995-03-13) →
 *   LI (l_shipdate > 1995-03-13) → SUM(revenue) GROUP BY orderKey
 *
 * Replicates all three join stages and the aggregation without Flink.
 * Aggregation is incremental per JoinedLineitem (mirrors Flink's per-element emit).
 */
public class AggregationExpectedGenerator {

    private static final long ORDERDATE_BEFORE_EPOCH_DAY = LocalDate.parse("1995-03-13").toEpochDay();
    private static final long SHIPDATE_AFTER_EPOCH_DAY   = LocalDate.parse("1995-03-13").toEpochDay();

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: AggregationExpectedGenerator <inputCSV> <outputCSV>");
            System.exit(1);
        }
        String inputPath = args[0];
        String outputPath = args[1];

        // Stage 1: custKey → customer alive
        Map<Long, Boolean> customerAlive = new HashMap<>();
        Map<Long, List<Order>> pendingOrders = new HashMap<>();

        // Stage 2: orderKey → ValidOrder
        Map<Long, ValidOrderRecord> orderState = new HashMap<>();
        // Stage 2: orderKey → buffered {sign, revenue} for LI that arrived before order
        Map<Long, List<double[]>> pendingLiBuffer = new HashMap<>();

        // Stage 3: orderKey → accumulated revenue + order metadata
        Map<Long, Double> runningRevenue = new HashMap<>();
        Map<Long, OrderMetadata> orderMetadata = new HashMap<>();

        List<String> outputLines = new ArrayList<>();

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
                // ---- Customer stream (Stage 1) ----
                long custKey = parseHeaderKey(header, "CU");
                if (custKey < 0 || tokens.length <= 5) continue;
                if (!"AUTOMOBILE".equals(tokens[5])) continue;

                if (isInsert) {
                    customerAlive.put(custKey, true);
                    List<Order> pending = pendingOrders.get(custKey);
                    if (pending != null) {
                        for (Order o : pending) {
                            if (o.orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY) {
                                ValidOrderRecord vo = new ValidOrderRecord(o.isInsert, o.orderKey, o.orderDateEpochDay, o.shipPriority);
                                orderState.put(o.orderKey, vo);
                                // Drain buffered LI revenues: add to runningRevenue
                                drainAndAggregate(o.orderKey, o.orderDateEpochDay, o.shipPriority,
                                                  runningRevenue, orderMetadata, pendingLiBuffer, outputLines);
                            }
                        }
                        pending.clear();
                    }
                } else {
                    customerAlive.put(custKey, false);
                    pendingOrders.put(custKey, new ArrayList<>());
                }

            } else if (header.startsWith("OR")) {
                // ---- Order stream (Stage 2) ----
                long orderKey = parseHeaderKey(header, "OR");
                if (orderKey < 0 || tokens.length <= 6) continue;

                long custKey;
                long orderDateEpochDay;
                int shipPriority;
                try {
                    custKey = Long.parseLong(tokens[0]);
                    orderDateEpochDay = LocalDate.parse(tokens[3]).toEpochDay();
                    shipPriority = Integer.parseInt(tokens[6]);
                } catch (Exception e) {
                    continue;
                }

                if (!(orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY)) continue;

                Boolean alive = customerAlive.get(custKey);
                if (alive != null && alive) {
                    ValidOrderRecord vo = new ValidOrderRecord(isInsert, orderKey, orderDateEpochDay, shipPriority);
                    if (isInsert) {
                        orderState.put(orderKey, vo);
                        // Order activates: drain buffered LI revenues
                        drainAndAggregate(orderKey, orderDateEpochDay, shipPriority,
                                          runningRevenue, orderMetadata, pendingLiBuffer, outputLines);
                    } else {
                        orderState.remove(orderKey);
                        // Order delete: reset
                        runningRevenue.put(orderKey, 0.0);
                        orderMetadata.remove(orderKey);
                        pendingLiBuffer.remove(orderKey);
                        outputLines.add(formatOrderRevenue(orderKey, 0, 0, 0.0));
                    }
                } else {
                    pendingOrders.computeIfAbsent(custKey, k -> new ArrayList<>())
                        .add(new Order(isInsert, orderKey, custKey, orderDateEpochDay, shipPriority));
                }

            } else if (header.startsWith("LI")) {
                // ---- Lineitem stream (Stage 3 input) ----
                long lineitemKey = parseHeaderKey(header, "LI");
                if (lineitemKey < 0 || tokens.length <= 10) continue;

                long orderKey;
                double extendedPrice;
                double discount;
                long shipDateEpochDay;
                try {
                    orderKey = Long.parseLong(tokens[0]);
                    extendedPrice = Double.parseDouble(tokens[5]);
                    discount = Double.parseDouble(tokens[6]);
                    shipDateEpochDay = LocalDate.parse(tokens[10]).toEpochDay();
                } catch (Exception e) {
                    continue;
                }

                if (!(shipDateEpochDay > SHIPDATE_AFTER_EPOCH_DAY)) continue;

                double revenue = extendedPrice * (1.0 - discount);

                ValidOrderRecord order = orderState.get(orderKey);
                if (order != null) {
                    // Order already active → incremental aggregate (mirrors Flink's aggregateLi)
                    aggregateIncrementally(isInsert, orderKey, order.orderDateEpochDay, order.shipPriority,
                                           revenue, runningRevenue, orderMetadata, outputLines);
                } else {
                    // LI first → buffer (sign, revenue)
                    pendingLiBuffer.computeIfAbsent(orderKey, k -> new ArrayList<>())
                        .add(new double[]{isInsert ? 1.0 : -1.0, revenue});
                }
            }
        }

        Files.write(Paths.get(outputPath), outputLines);
        System.out.println("Expected aggregation output written: " + outputLines.size() + " lines to " + outputPath);
    }

    /**
     * Drain all buffered LI revenues for this orderKey and emit the resulting revenue.
     * Called when an order first becomes active (first insert).
     */
    private static void drainAndAggregate(long orderKey, long orderDateEpochDay, int shipPriority,
                                         Map<Long, Double> runningRevenue,
                                         Map<Long, OrderMetadata> orderMetadata,
                                         Map<Long, List<double[]>> pendingLiBuffer,
                                         List<String> outputLines) {
        List<double[]> pending = pendingLiBuffer.remove(orderKey);
        double total = 0.0;
        if (pending != null) {
            for (double[] p : pending) {
                total += p[0] * p[1]; // sign * revenue
            }
        }
        runningRevenue.put(orderKey, total);
        orderMetadata.put(orderKey, new OrderMetadata(orderDateEpochDay, shipPriority));
        outputLines.add(formatOrderRevenue(orderKey, orderDateEpochDay, shipPriority, total));
    }

    /**
     * Incrementally aggregate a new LI (either insert or delete).
     * Mirrors Flink's AggregationFunction.processElement for insert/delete.
     */
    private static void aggregateIncrementally(boolean isInsert, long orderKey,
                                               long orderDateEpochDay, int shipPriority, double revenue,
                                               Map<Long, Double> runningRevenue,
                                               Map<Long, OrderMetadata> orderMetadata,
                                               List<String> outputLines) {
        Double current = runningRevenue.get(orderKey);
        if (current == null) current = 0.0;
        if (isInsert) {
            runningRevenue.put(orderKey, current + revenue);
        } else {
            // Delete: reset to 0 (matching Flink behavior)
            runningRevenue.put(orderKey, 0.0);
        }
        if (!orderMetadata.containsKey(orderKey)) {
            orderMetadata.put(orderKey, new OrderMetadata(orderDateEpochDay, shipPriority));
        }
        OrderMetadata meta = orderMetadata.get(orderKey);
        outputLines.add(formatOrderRevenue(orderKey, meta.orderDateEpochDay, meta.shipPriority,
                                           runningRevenue.get(orderKey)));
    }

    private static String formatOrderRevenue(long orderKey, long orderDateEpochDay, int shipPriority, double revenue) {
        if (orderDateEpochDay == 0) {
            return orderKey + "||" + shipPriority + "|" + String.format("%.2f", revenue);
        }
        LocalDate d = LocalDate.ofEpochDay(orderDateEpochDay);
        return orderKey + "|" + d.toString() + "|" + shipPriority + "|" + String.format("%.2f", revenue);
    }

    private static long parseHeaderKey(String header, String prefix) {
        try {
            return Long.parseLong(header.substring(prefix.length()));
        } catch (Exception e) {
            return -1;
        }
    }

    private static String[] splitTokens(String rest) {
        String[] tokens = rest.split("\\|", -1);
        if (tokens.length > 0 && tokens[tokens.length - 1].isEmpty()) {
            String[] trimmed = new String[tokens.length - 1];
            System.arraycopy(tokens, 0, trimmed, 0, trimmed.length);
            return trimmed;
        }
        return tokens;
    }

    // ---- Record types ----

    private static class ValidOrderRecord {
        boolean isInsert;
        long orderKey;
        long orderDateEpochDay;
        int shipPriority;
        ValidOrderRecord(boolean isInsert, long orderKey, long orderDateEpochDay, int shipPriority) {
            this.isInsert = isInsert; this.orderKey = orderKey;
            this.orderDateEpochDay = orderDateEpochDay; this.shipPriority = shipPriority;
        }
    }

    private static class OrderMetadata {
        long orderDateEpochDay;
        int shipPriority;
        OrderMetadata(long orderDateEpochDay, int shipPriority) {
            this.orderDateEpochDay = orderDateEpochDay; this.shipPriority = shipPriority;
        }
    }
}