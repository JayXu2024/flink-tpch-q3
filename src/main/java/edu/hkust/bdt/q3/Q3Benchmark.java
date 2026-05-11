package edu.hkust.bdt.q3;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Lineitem;
import edu.hkust.bdt.q3.model.Order;
import edu.hkust.bdt.q3.process.AggregationFunction;
import edu.hkust.bdt.q3.process.AggregationFunction.OrderRevenue;
import edu.hkust.bdt.q3.process.CustomerProcessFunction;
import edu.hkust.bdt.q3.process.LineitemJoinFunction;
import edu.hkust.bdt.q3.process.LineitemJoinFunction.JoinedLineitem;
import edu.hkust.bdt.q3.process.OrdersProcessFunction;
import edu.hkust.bdt.q3.process.OrdersProcessFunction.ValidOrder;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.utils.ParameterTool;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.util.OutputTag;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/**
 * Benchmark harness for TPC-H Q3.
 *
 * Runs the Q3 pipeline in a local Flink environment with configurable parallelism.
 * Measures throughput (records/sec) and wall-clock time.
 *
 * Usage:
 *   mvn compile exec:java -Dexec.mainClass=edu.hkust.bdt.q3.Q3Benchmark \
 *       -Dexec.args="--input data_sf1/input_data_sf1.csv --output /tmp/q3_out.csv --parallelism 4 --warmup 1 --runs 3"
 *
 * To run all parallelism tests and get a comparison table:
 *   ./benchmark.sh  (run from Flink project directory)
 */
public class Q3Benchmark {

    private static final int DEFAULT_SLOTS_PER_TM = 4;

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        final String inputPath  = params.get("input",  "input_data_all.csv");
        final String outputPath = params.get("output", "/tmp/q3_result.csv");
        final int parallelism    = params.getInt("parallelism", 1);
        final int warmupRuns    = params.getInt("warmup", 0);
        final int measureRuns   = params.getInt("runs", 3);

        // Count input lines for throughput calculation
        final long inputLines = countLines(inputPath);
        System.out.printf("=== Q3 Benchmark ===%n");
        System.out.printf("  Input file   : %s  (%,d lines)%n", inputPath, inputLines);
        System.out.printf("  Parallelism  : %d%n", parallelism);
        System.out.printf("  Warmup runs  : %d%n", warmupRuns);
        System.out.printf("  Measure runs : %d%n", measureRuns);
        System.out.printf("  Output file  : %s%n", outputPath);
        System.out.println();

        // ---- Warmup runs ----
        for (int i = 0; i < warmupRuns; i++) {
            System.out.printf("[Warmup %d/%d]%n", i + 1, warmupRuns);
            runJob(inputPath, outputPath, parallelism, false);
        }

        // ---- Measure runs ----
        double[] times = new double[measureRuns];
        for (int i = 0; i < measureRuns; i++) {
            System.out.printf("[Run %d/%d]%n", i + 1, measureRuns);
            times[i] = runJob(inputPath, outputPath, parallelism, true);
        }

        // ---- Report ----
        System.out.println();
        System.out.println("=== Results ===");
        System.out.printf("  Input size       : %,d lines%n", inputLines);
        System.out.printf("  Parallelism      : %d%n", parallelism);
        System.out.println();
        System.out.println("  Wall-clock times (seconds):");
        for (int i = 0; i < measureRuns; i++) {
            System.out.printf("    Run %d: %.3f s  (%.0f records/sec)%n",
                    i + 1, times[i], inputLines / times[i]);
        }
        double avg = java.util.Arrays.stream(times).average().orElse(0);
        double min = java.util.Arrays.stream(times).min().orElse(0);
        System.out.printf("%n  Average: %.3f s  (%.0f records/sec)%n", avg, inputLines / avg);
        System.out.printf("  Best:    %.3f s  (%.0f records/sec)%n", min, inputLines / min);

        // Write summary CSV
        writeSummaryCsv(parallelism, inputLines, times);
    }

    private static double runJob(String inputPath,
                                 String outputPath, int parallelism, boolean verbose)
            throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().enableObjectReuse();
        env.setParallelism(parallelism);

        final OutputTag<String> customerTag = new OutputTag<>("customer-lines") {};
        final OutputTag<String> ordersTag    = new OutputTag<>("orders-lines") {};
        final OutputTag<String> lineitemTag  = new OutputTag<>("lineitem-lines") {};

        SingleOutputStreamOperator<String> routed =
                env.readTextFile(inputPath)
                        .assignTimestampsAndWatermarks(
                                WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ZERO)
                                        .withIdleness(Duration.ofSeconds(30))
                                        .withTimestampAssigner((line, ts) -> 0L))
                        .process(new Router(customerTag, ordersTag, lineitemTag))
                        .name("router.splitByType");

        DataStream<String> customerLines = routed.getSideOutput(customerTag);
        DataStream<String> ordersLines   = routed.getSideOutput(ordersTag);
        DataStream<String> lineitemLines = routed.getSideOutput(lineitemTag);

        // CU → filter(AUTOMOBILE)
        DataStream<Customer> customers =
                customerLines.process(new CustomerProcessFunction()).name("customer.process");

        // OR parse
        DataStream<Order> ordersParsed =
                ordersLines
                        .map(new OrderParseMapFunction())
                        .filter(o -> o != null)
                        .name("orders.parse");

        // CU + OR → ValidOrder (keyed by custKey)
        DataStream<ValidOrder> validOrders =
                customers.keyBy(c -> c.custKey)
                        .connect(ordersParsed.keyBy(o -> o.custKey))
                        .process(new OrdersProcessFunction())
                        .name("orders.customerJoin");

        // LI parse
        DataStream<Lineitem> lineitemsParsed =
                lineitemLines
                        .map(new LineitemParseMapFunction())
                        .filter(li -> li != null)
                        .name("lineitem.parse");

        // ValidOrder + LI → JoinedLineitem (keyed by orderKey)
        DataStream<JoinedLineitem> joinedLineitems =
                validOrders.keyBy(vo -> vo.orderKey)
                        .connect(lineitemsParsed.keyBy(li -> li.orderKey))
                        .process(new LineitemJoinFunction())
                        .name("lineitem.join");

        // JoinedLineitem → OrderRevenue (GROUP BY orderKey, SUM revenue)
        DataStream<OrderRevenue> aggregated =
                joinedLineitems.keyBy(jl -> jl.orderKey)
                        .process(new AggregationFunction())
                        .name("aggregation");

        // Sink: write results
        aggregated
                .map((MapFunction<OrderRevenue, String>) or -> {
                    LocalDate d = LocalDate.ofEpochDay(or.orderDateEpochDay);
                    return String.format("%d|%s|%d|%.2f",
                            or.orderKey,
                            d.format(DateTimeFormatter.ISO_LOCAL_DATE),
                            or.shipPriority,
                            or.revenue);
                })
                .setParallelism(1)
                .writeAsText(outputPath, org.apache.flink.core.fs.FileSystem.WriteMode.OVERWRITE)
                .name("sink.q3Result");

        // Discard intermediate streams
        customers.addSink(new DiscardingSink<>()).name("sink.customers.discard");
        lineitemLines.addSink(new DiscardingSink<>()).name("sink.lineitemLines.discard");

        long start = System.currentTimeMillis();
        env.execute("TPC-H Q3 Benchmark P=" + parallelism);
        long elapsed = System.currentTimeMillis() - start;

        if (verbose) {
            long outLines = 0;
            File f = new File(outputPath);
            if (f.exists() && f.length() > 0) {
                outLines = countLines(outputPath);
            }
            System.out.printf("    -> Wrote %,d result lines in %.3f s%n", outLines, elapsed / 1000.0);
        }

        return elapsed / 1000.0;
    }

    private static long countLines(String path) {
        try {
            java.io.BufferedReader r = new java.io.BufferedReader(
                    new java.io.FileReader(path));
            long count = 0;
            while (r.readLine() != null) count++;
            r.close();
            return count;
        } catch (Exception e) {
            return -1;
        }
    }

    private static synchronized void writeSummaryCsv(
            int parallelism, long inputLines, double[] times) {
        File f = new File("benchmark_summary.csv");
        boolean append = f.exists();
        try (PrintWriter pw = new PrintWriter(new FileWriter(f, true))) {
            if (!append) {
                pw.println("parallelism,input_lines,avg_time_s,best_time_s,avg_throughput_rec_per_sec");
            }
            double avg = java.util.Arrays.stream(times).average().orElse(0);
            double min = java.util.Arrays.stream(times).min().orElse(0);
            pw.printf("%d,%d,%.3f,%.3f,%.0f%n",
                    parallelism, inputLines, avg, min, inputLines / avg);
        } catch (Exception e) {
            System.err.println("Warning: could not write summary CSV: " + e.getMessage());
        }
    }

    // ---- Copied from Q3FlinkJob for self-contained harness ----

    private static class Router extends org.apache.flink.streaming.api.functions.ProcessFunction<String, String> {
        private final OutputTag<String> customerTag;
        private final OutputTag<String> ordersTag;
        private final OutputTag<String> lineitemTag;
        Router(OutputTag<String> customerTag, OutputTag<String> ordersTag, OutputTag<String> lineitemTag) {
            this.customerTag = customerTag; this.ordersTag = ordersTag; this.lineitemTag = lineitemTag;
        }
        @Override
        public void processElement(String line, Context ctx, org.apache.flink.util.Collector<String> out) {
            if (line == null) return;
            String s = line.trim();
            if (s.isEmpty() || s.length() < 4) return;
            char sign = s.charAt(0);
            if (sign != '+' && sign != '-') return;
            int bar = s.indexOf('|');
            if (bar < 0) return;
            String header = s.substring(1, bar);
            if (header.startsWith("CU")) ctx.output(customerTag, s);
            else if (header.startsWith("OR")) ctx.output(ordersTag, s);
            else if (header.startsWith("LI")) ctx.output(lineitemTag, s);
        }
    }

    public static class OrderParseMapFunction implements MapFunction<String, Order> {
        private static final int IDX_O_CUSTKEY = 0, IDX_O_ORDERDATE = 3, IDX_O_SHIPPRIORITY = 6;
        @Override public Order map(String line) {
            if (line == null) return null;
            String s = line.trim();
            if (s.isEmpty() || s.length() < 4) return null;
            char sign = s.charAt(0);
            if (sign != '+' && sign != '-') return null;
            boolean isInsert = (sign == '+');
            int bar = s.indexOf('|');
            if (bar < 0) return null;
            String header = s.substring(1, bar);
            if (!header.startsWith("OR") || header.length() < 3) return null;
            long orderKey;
            try { orderKey = Long.parseLong(header.substring(2)); } catch (NumberFormatException e) { return null; }
            String[] tokens = splitTokens(s.substring(bar + 1));
            if (tokens.length <= IDX_O_SHIPPRIORITY) return null;
            long custKey, orderDateEpochDay; int shipPriority;
            try {
                custKey = Long.parseLong(tokens[IDX_O_CUSTKEY]);
                orderDateEpochDay = LocalDate.parse(tokens[IDX_O_ORDERDATE]).toEpochDay();
                shipPriority = Integer.parseInt(tokens[IDX_O_SHIPPRIORITY]);
            } catch (Exception e) { return null; }
            return new Order(isInsert, orderKey, custKey, orderDateEpochDay, shipPriority);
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

    public static class LineitemParseMapFunction implements MapFunction<String, Lineitem> {
        private static final int IDX_L_ORDERKEY = 0, IDX_L_EXTENDEDPRICE = 5, IDX_L_DISCOUNT = 6, IDX_L_SHIPDATE = 10;
        @Override public Lineitem map(String line) {
            if (line == null) return null;
            String s = line.trim();
            if (s.isEmpty() || s.length() < 4) return null;
            char sign = s.charAt(0);
            if (sign != '+' && sign != '-') return null;
            boolean isInsert = (sign == '+');
            int bar = s.indexOf('|');
            if (bar < 0) return null;
            String header = s.substring(1, bar);
            if (!header.startsWith("LI") || header.length() < 3) return null;
            try { Long.parseLong(header.substring(2)); } catch (NumberFormatException e) { return null; }
            String[] tokens = splitTokens(s.substring(bar + 1));
            if (tokens.length <= IDX_L_SHIPDATE) return null;
            long orderKey; double extendedPrice, discount; long shipDateEpochDay;
            try {
                orderKey = Long.parseLong(tokens[IDX_L_ORDERKEY]);
                extendedPrice = Double.parseDouble(tokens[IDX_L_EXTENDEDPRICE]);
                discount = Double.parseDouble(tokens[IDX_L_DISCOUNT]);
                shipDateEpochDay = LocalDate.parse(tokens[IDX_L_SHIPDATE]).toEpochDay();
            } catch (Exception e) { return null; }
            double revenueContribution = extendedPrice * (1.0 - discount);
            return new Lineitem(isInsert, orderKey, revenueContribution, shipDateEpochDay);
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
}
