package edu.hkust.bdt.q3;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Order;
import edu.hkust.bdt.q3.process.OrdersProcessFunction;

import java.io.*;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;

/**
 * Standalone expected-output generator for OrdersProcessFunction.
 * Replicates the entire CU→OR join logic without Flink.
 *
 * Usage: java -cp target/classes ExpectedOutputGenerator input_data_all.csv output.csv
 */
public class ExpectedOutputGenerator {

    private static final long ORDERDATE_BEFORE_EPOCH_DAY = LocalDate.parse("1995-03-13").toEpochDay();

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: ExpectedOutputGenerator <inputCSV> <outputCSV>");
            System.exit(1);
        }
        String inputPath = args[0];
        String outputPath = args[1];

        // state: custKey → customerAlive flag
        Map<Long, Boolean> customerAlive = new HashMap<>();
        // state: custKey → list of pending orders (that arrived before customer)
        Map<Long, List<Order>> pendingOrders = new HashMap<>();
        // output collector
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

            if (header.startsWith("CU")) {
                // ---- Customer stream ----
                if (!header.startsWith("CU") || header.length() < 3) continue;
                long custKey;
                try {
                    custKey = Long.parseLong(header.substring(2));
                } catch (NumberFormatException e) {
                    continue;
                }
                String[] tokens = splitTokens(rest);
                int IDX_C_MKTSEGMENT = 5;
                if (tokens.length <= IDX_C_MKTSEGMENT) continue;
                String seg = tokens[IDX_C_MKTSEGMENT];
                if (seg == null || !seg.equals("AUTOMOBILE")) continue;

                // Process customer: same logic as OrdersProcessFunction.processElement1
                if (isInsert) {
                    customerAlive.put(custKey, true);
                    // release buffered qualifying orders
                    List<Order> pending = pendingOrders.get(custKey);
                    if (pending != null) {
                        for (Order o : pending) {
                            if (o.orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY) {
                                outputLines.add(formatValidOrder(o.isInsert, o.orderKey, o.orderDateEpochDay, o.shipPriority));
                            }
                        }
                        pending.clear();
                    }
                } else {
                    customerAlive.put(custKey, false);
                    pendingOrders.put(custKey, new ArrayList<>());
                }

            } else if (header.startsWith("OR")) {
                // ---- Order stream ----
                if (!header.startsWith("OR") || header.length() < 3) continue;
                long orderKey;
                try {
                    orderKey = Long.parseLong(header.substring(2));
                } catch (NumberFormatException e) {
                    continue;
                }

                String[] tokens = splitTokens(rest);
                // Q3FlinkJob.OrderParseMapFunction indices
                int IDX_O_CUSTKEY = 0;
                int IDX_O_ORDERDATE = 3;
                int IDX_O_SHIPPRIORITY = 6;
                if (tokens.length <= IDX_O_SHIPPRIORITY) continue;

                long custKey;
                long orderDateEpochDay;
                int shipPriority;
                try {
                    custKey = Long.parseLong(tokens[IDX_O_CUSTKEY]);
                    orderDateEpochDay = LocalDate.parse(tokens[IDX_O_ORDERDATE]).toEpochDay();
                    shipPriority = Integer.parseInt(tokens[IDX_O_SHIPPRIORITY]);
                } catch (Exception e) {
                    continue;
                }

                Order order = new Order(isInsert, orderKey, custKey, orderDateEpochDay, shipPriority);

                // Filter: orderdate < 1995-03-13
                if (!(orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY)) {
                    continue;
                }

                Boolean alive = customerAlive.get(custKey);
                if (alive != null && alive) {
                    // Customer already alive → emit directly
                    outputLines.add(formatValidOrder(isInsert, orderKey, orderDateEpochDay, shipPriority));
                } else {
                    // Order first → buffer until customer insert
                    pendingOrders.computeIfAbsent(custKey, k -> new ArrayList<>())
                        .add(new Order(isInsert, orderKey, custKey, orderDateEpochDay, shipPriority));
                }
            }
            // LI records are ignored by this stage (routing only, not part of CU-OR join)
        }

        Files.write(Paths.get(outputPath), outputLines);
        System.out.println("Expected output written: " + outputLines.size() + " lines to " + outputPath);
    }

    private static String formatValidOrder(boolean isInsert, long orderKey, long orderDateEpochDay, int shipPriority) {
        return (isInsert ? "+" : "-") + orderKey + "|" + orderDateEpochDay + "|" + shipPriority;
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
}