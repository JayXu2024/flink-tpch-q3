package edu.hkust.bdt.q3;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Order;
import edu.hkust.bdt.q3.process.LineitemJoinFunction.JoinedLineitem;

import java.io.*;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;

/**
 * Standalone expected-output generator for LineitemJoinFunction.
 * Replicates the entire CU → OR → LI join logic without Flink.
 *
 * Usage: java -cp target/classes LineitemJoinExpectedGenerator input_data_all.csv output.csv
 */
public class LineitemJoinExpectedGenerator {

    private static final long ORDERDATE_BEFORE_EPOCH_DAY = LocalDate.parse("1995-03-13").toEpochDay();
    private static final long SHIPDATE_AFTER_EPOCH_DAY = LocalDate.parse("1995-03-13").toEpochDay();

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: LineitemJoinExpectedGenerator <inputCSV> <outputCSV>");
            System.exit(1);
        }
        String inputPath = args[0];
        String outputPath = args[1];

        // Stage 1 state: custKey → customer alive (AUTOMOBILE only)
        Map<Long, Boolean> customerAlive = new HashMap<>();
        // Stage 1 state: custKey → list of pending orders
        Map<Long, List<Order>> pendingOrders = new HashMap<>();
        // Stage 1 output buffer
        List<Order> stage1Output = new ArrayList<>();

        // Stage 2 state: orderKey → ValidOrder (order insert that passed date filter)
        Map<Long, ValidOrderRecord> orderState = new HashMap<>();
        // Stage 2 state: orderKey → list of pending lineitems
        Map<Long, List<LineitemRecord>> pendingLineitems = new HashMap<>();
        // Final output
        List<String> outputLines = new ArrayList<>();

        List<String> allLines = Files.readAllLines(Paths.get(inputPath));

        // ---- Pass 1: CU → OR join (same as ExpectedOutputGenerator) ----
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

            if (header.startsWith("CU")) {
                long custKey = parseHeaderKey(header, "CU");
                if (custKey < 0) continue;
                String[] tokens = splitTokens(rest);
                if (tokens.length <= 5) continue;
                if (!"AUTOMOBILE".equals(tokens[5])) continue;

                if (isInsert) {
                    customerAlive.put(custKey, true);
                    List<Order> pending = pendingOrders.get(custKey);
                    if (pending != null) {
                        for (Order o : pending) {
                            if (o.orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY) {
                                stage1Output.add(o);
                            }
                        }
                        pending.clear();
                    }
                } else {
                    customerAlive.put(custKey, false);
                    pendingOrders.put(custKey, new ArrayList<>());
                }

            } else if (header.startsWith("OR")) {
                long orderKey = parseHeaderKey(header, "OR");
                if (orderKey < 0) continue;

                String[] tokens = splitTokens(rest);
                if (tokens.length <= 6) continue;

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

                Order order = new Order(isInsert, orderKey, custKey, orderDateEpochDay, shipPriority);

                if (!(orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY)) continue;

                Boolean alive = customerAlive.get(custKey);
                if (alive != null && alive) {
                    stage1Output.add(order);
                } else {
                    pendingOrders.computeIfAbsent(custKey, k -> new ArrayList<>()).add(order);
                }
            }
        }

        // ---- Pass 2: OR → LI join (LineitemJoin logic) ----
        // Re-read CSV or process remaining LI lines through stage1 output
        // We have stage1Output which is List<Order> of ValidOrders
        // But we need to process all LI lines in order with the orderState

        // Create a map of orderKey → ValidOrderRecord from stage1Output
        Map<Long, ValidOrderRecord> validOrders = new HashMap<>();
        for (Order o : stage1Output) {
            validOrders.put(o.orderKey, new ValidOrderRecord(o.isInsert, o.orderKey, o.orderDateEpochDay, o.shipPriority));
        }

        // Second pass through CSV for LI lines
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

            if (!header.startsWith("LI")) continue;

            long lineitemKey = parseHeaderKey(header, "LI");
            if (lineitemKey < 0) continue;

            String[] tokens = splitTokens(rest);
            if (tokens.length <= 10) continue;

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

            // Filter: l_shipdate > '1995-03-13'
            if (!(shipDateEpochDay > SHIPDATE_AFTER_EPOCH_DAY)) continue;

            LineitemRecord li = new LineitemRecord(isInsert, orderKey, extendedPrice, discount, shipDateEpochDay);

            ValidOrderRecord order = validOrders.get(orderKey);
            if (order != null) {
                // Order already in validOrders → emit directly
                outputLines.add(formatJoined(order, li));
            } else {
                // LI first → buffer
                pendingLineitems.computeIfAbsent(orderKey, k -> new ArrayList<>()).add(li);
            }
        }

        // Now we need to also process OR lines that came AFTER their LI lines (the buffered ones)
        // Reset and do a proper streaming simulation
        // Actually our approach above has a flaw: we built validOrders first, so we can't handle
        // LI arriving before OR in a true streaming manner. Let's redo with a proper two-pass approach:
        // Pass 1: process all CU + OR → produce validOrders map (orders that passed CU join and date filter)
        // Pass 2: process all LI → join with validOrders, handle buffered LI when order appears
        // But if order appears after LI, we'd miss it. So we need to handle the case where OR comes
        // after LI for the same orderKey.

        // Let me redo this properly using a single-pass streaming simulation
        // that tracks both stages simultaneously

        outputLines.clear();

        // Reset state
        customerAlive.clear();
        pendingOrders.clear();
        orderState.clear();
        pendingLineitems.clear();

        // Single pass through the file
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

            if (header.startsWith("CU")) {
                // ---- Customer stream (Stage 1) ----
                long custKey = parseHeaderKey(header, "CU");
                if (custKey < 0) continue;
                String[] tokens = splitTokens(rest);
                if (tokens.length <= 5) continue;
                if (!"AUTOMOBILE".equals(tokens[5])) continue;

                if (isInsert) {
                    customerAlive.put(custKey, true);
                    List<Order> pending = pendingOrders.get(custKey);
                    if (pending != null) {
                        for (Order o : pending) {
                            if (o.orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY) {
                                // Order qualifies → enter Stage 2 (orderState)
                                ValidOrderRecord vo = new ValidOrderRecord(o.isInsert, o.orderKey, o.orderDateEpochDay, o.shipPriority);
                                orderState.put(o.orderKey, vo);
                                // Release buffered lineitems for this orderKey
                                List<LineitemRecord> pendingLi = pendingLineitems.remove(o.orderKey);
                                if (pendingLi != null) {
                                    for (LineitemRecord li : pendingLi) {
                                        outputLines.add(formatJoined(vo, li));
                                    }
                                }
                            }
                        }
                        pending.clear();
                    }
                } else {
                    customerAlive.put(custKey, false);
                    pendingOrders.put(custKey, new ArrayList<>());
                }

            } else if (header.startsWith("OR")) {
                // ---- Order stream (Stage 1 input, Stage 2 trigger) ----
                long orderKey = parseHeaderKey(header, "OR");
                if (orderKey < 0) continue;

                String[] tokens = splitTokens(rest);
                if (tokens.length <= 6) continue;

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

                Order order = new Order(isInsert, orderKey, custKey, orderDateEpochDay, shipPriority);

                if (!(orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY)) continue;

                Boolean alive = customerAlive.get(custKey);
                if (alive != null && alive) {
                    // Customer already alive → qualify for Stage 2
                    ValidOrderRecord vo = new ValidOrderRecord(order.isInsert, order.orderKey, order.orderDateEpochDay, order.shipPriority);
                    if (isInsert) {
                        orderState.put(orderKey, vo);
                    } else {
                        orderState.remove(orderKey);
                    }
                    // Release buffered lineitems
                    List<LineitemRecord> pendingLi = pendingLineitems.remove(orderKey);
                    if (pendingLi != null) {
                        for (LineitemRecord li : pendingLi) {
                            outputLines.add(formatJoined(vo, li));
                        }
                    }
                } else {
                    // Customer not yet → buffer in Stage 1
                    pendingOrders.computeIfAbsent(custKey, k -> new ArrayList<>()).add(order);
                }

            } else if (header.startsWith("LI")) {
                // ---- Lineitem stream (Stage 2) ----
                long lineitemKey = parseHeaderKey(header, "LI");
                if (lineitemKey < 0) continue;

                String[] tokens = splitTokens(rest);
                if (tokens.length <= 10) continue;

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

                // Filter: l_shipdate > '1995-03-13'
                if (!(shipDateEpochDay > SHIPDATE_AFTER_EPOCH_DAY)) continue;

                LineitemRecord li = new LineitemRecord(isInsert, orderKey, extendedPrice, discount, shipDateEpochDay);

                ValidOrderRecord order = orderState.get(orderKey);
                if (order != null) {
                    // Order already active → emit directly
                    outputLines.add(formatJoined(order, li));
                } else {
                    // LI first → buffer
                    pendingLineitems.computeIfAbsent(orderKey, k -> new ArrayList<>()).add(li);
                }
            }
        }

        Files.write(Paths.get(outputPath), outputLines);
        System.out.println("Expected output written: " + outputLines.size() + " lines to " + outputPath);
    }

    private static String formatJoined(ValidOrderRecord order, LineitemRecord li) {
        // revenueContribution = l_extendedprice * (1 - l_discount)
        double revenue = li.extendedPrice * (1.0 - li.discount);
        return (li.isInsert ? "+" : "-")
            + li.orderKey + "|"
            + order.orderDateEpochDay + "|"
            + order.shipPriority + "|"
            + String.format("%.2f", revenue);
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
            this.isInsert = isInsert;
            this.orderKey = orderKey;
            this.orderDateEpochDay = orderDateEpochDay;
            this.shipPriority = shipPriority;
        }
    }

    private static class LineitemRecord {
        boolean isInsert;
        long orderKey;
        double extendedPrice;
        double discount;
        long shipDateEpochDay;

        LineitemRecord(boolean isInsert, long orderKey, double extendedPrice, double discount, long shipDateEpochDay) {
            this.isInsert = isInsert;
            this.orderKey = orderKey;
            this.extendedPrice = extendedPrice;
            this.discount = discount;
            this.shipDateEpochDay = shipDateEpochDay;
        }
    }
}