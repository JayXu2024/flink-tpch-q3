package edu.hkust.bdt.q3;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Order;
import edu.hkust.bdt.q3.process.CustomerProcessFunction;
import edu.hkust.bdt.q3.process.OrdersProcessFunction;
import edu.hkust.bdt.q3.process.OrdersProcessFunction.ValidOrder;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

/**
 * Test harness: runs the Q3 pipeline in local Flink and writes VALID_ORDERS
 * to a text file for comparison against the expected-output generator.
 */
public class Q3TestHarness {

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        final String inputPath  = params.get("input",  "input_data_all.csv");
        final String outputPath = params.get("output", "actual_valid_orders.csv");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().enableObjectReuse();
        env.setParallelism(1);

        // ---- Step 1: route mixed CSV lines to typed side-outputs ----
        SingleOutputStreamOperator<String> routed =
            env.readTextFile(inputPath)
                .assignTimestampsAndWatermarks(
                    WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ZERO)
                        .withIdleness(Duration.ofSeconds(30))
                        .withTimestampAssigner((line, ts) -> 0L))
                .process(new Router())
                .name("router.splitByType");

        DataStream<String> customerLines =
            routed.getSideOutput(new org.apache.flink.util.OutputTag<>("customer-lines") {});
        DataStream<String> ordersLines =
            routed.getSideOutput(new org.apache.flink.util.OutputTag<>("orders-lines") {});

        // ---- Step 2: Customer branch — filter AUTOMOBILE ----
        DataStream<Customer> customers =
            customerLines
                .process(new CustomerProcessFunction())
                .name("customer.process");

        // ---- Step 3: Order parse (same as Q3FlinkJob.OrderParseMapFunction) ----
        DataStream<Order> ordersParsed =
            ordersLines
                .map(new OrderParseMapFunction())
                .filter(o -> o != null)
                .name("orders.parse");

        // ---- Step 4: KeyedCoProcessFunction join on custKey ----
        DataStream<ValidOrder> validOrders =
            customers.keyBy(c -> c.custKey)
                    .connect(ordersParsed.keyBy(o -> o.custKey))
                    .process(new OrdersProcessFunction())
                    .name("orders.customerJoin");

        // ---- Step 5: write output to file ----
        validOrders
            .map((MapFunction<ValidOrder, String>) vo -> {
                LocalDate d = LocalDate.ofEpochDay(vo.orderDateEpochDay);
                return (vo.isInsert ? "+" : "-")
                    + vo.orderKey + "|"
                    + d.format(DateTimeFormatter.ISO_LOCAL_DATE) + "|"
                    + vo.shipPriority;
            })
            .setParallelism(1)
            .writeAsText(outputPath)
            .name("sink.validOrders");

        env.execute("Q3TestHarness");
    }

    // ------------------------------------------------------------------------

    /** Routes raw CSV lines into CU / OR / LI side-outputs. */
    public static class Router extends org.apache.flink.streaming.api.functions.ProcessFunction<String, String> {
        @Override
        public void processElement(String line, Context ctx, org.apache.flink.util.Collector<String> out) throws Exception {
            if (line == null) return;
            String s = line.trim();
            if (s.isEmpty() || s.length() < 4) return;
            char sign = s.charAt(0);
            if (sign != '+' && sign != '-') return;
            int bar = s.indexOf('|');
            if (bar < 0) return;
            String header = s.substring(1, bar);
            if (header.startsWith("CU")) {
                ctx.output(new org.apache.flink.util.OutputTag<>("customer-lines") {}, s);
            } else if (header.startsWith("OR")) {
                ctx.output(new org.apache.flink.util.OutputTag<>("orders-lines") {}, s);
            } else if (header.startsWith("LI")) {
                ctx.output(new org.apache.flink.util.OutputTag<>("lineitem-lines") {}, s);
            }
        }
    }

    /** Parses OR raw lines into Order objects (mirrors Q3FlinkJob.OrderParseMapFunction). */
    public static class OrderParseMapFunction implements MapFunction<String, Order> {
        private static final int IDX_O_CUSTKEY = 0;
        private static final int IDX_O_ORDERDATE = 3;
        private static final int IDX_O_SHIPPRIORITY = 6;

        @Override
        public Order map(String line) {
            if (line == null) return null;
            String s = line.trim();
            if (s.isEmpty() || s.length() < 4) return null;

            char sign = s.charAt(0);
            boolean isInsert;
            if (sign == '+') isInsert = true;
            else if (sign == '-') isInsert = false;
            else return null;

            int bar = s.indexOf('|');
            if (bar < 0) return null;

            String header = s.substring(1, bar);
            if (!header.startsWith("OR") || header.length() < 3) return null;

            long orderKey;
            try {
                orderKey = Long.parseLong(header.substring(2));
            } catch (NumberFormatException ex) {
                return null;
            }

            String rest = s.substring(bar + 1);
            String[] tokens = rest.split("\\|", -1);
            if (tokens.length > 0 && tokens[tokens.length - 1].isEmpty()) {
                String[] trimmed = new String[tokens.length - 1];
                System.arraycopy(tokens, 0, trimmed, 0, trimmed.length);
                tokens = trimmed;
            }

            if (tokens.length <= IDX_O_SHIPPRIORITY) return null;

            long custKey;
            long orderDateEpochDay;
            int shipPriority;
            try {
                custKey = Long.parseLong(tokens[IDX_O_CUSTKEY]);
                orderDateEpochDay = LocalDate.parse(tokens[IDX_O_ORDERDATE]).toEpochDay();
                shipPriority = Integer.parseInt(tokens[IDX_O_SHIPPRIORITY]);
            } catch (Exception ex) {
                return null;
            }

            return new Order(isInsert, orderKey, custKey, orderDateEpochDay, shipPriority);
        }
    }
}