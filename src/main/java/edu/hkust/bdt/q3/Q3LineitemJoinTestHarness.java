package edu.hkust.bdt.q3;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Lineitem;
import edu.hkust.bdt.q3.model.Order;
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

import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

/**
 * Full Q3 pipeline test harness:
 *   CU → filter(AUTOMOBILE) → OR → join(custKey) → ValidOrder → LI → join(orderKey) → JoinedLineitem
 *
 * Writes final JoinedLineitem output to a CSV file for comparison with expected output.
 */
public class Q3LineitemJoinTestHarness {

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        final String inputPath  = params.get("input",  "input_data_all.csv");
        final String outputPath = params.get("output", "actual_joined_lineitems.csv");

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().enableObjectReuse();
        env.setParallelism(1);

        // ---- Step 1: route CU / OR / LI ----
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
        DataStream<String> lineitemLines =
            routed.getSideOutput(new org.apache.flink.util.OutputTag<>("lineitem-lines") {});

        // ---- Step 2: CU → filter(AUTOMOBILE) ----
        DataStream<Customer> customers =
            customerLines.process(new CustomerProcessFunction()).name("customer.process");

        // ---- Step 3: OR parse ----
        DataStream<Order> ordersParsed =
            ordersLines
                .map(new OrderParseMapFunction())
                .filter(o -> o != null)
                .name("orders.parse");

        // ---- Step 4: CU + OR → ValidOrder (keyed by custKey) ----
        DataStream<ValidOrder> validOrders =
            customers.keyBy(c -> c.custKey)
                    .connect(ordersParsed.keyBy(o -> o.custKey))
                    .process(new OrdersProcessFunction())
                    .name("orders.customerJoin");

        // ---- Step 5: LI parse ----
        DataStream<Lineitem> lineitemsParsed =
            lineitemLines
                .map(new LineitemParseMapFunction())
                .filter(li -> li != null)
                .name("lineitem.parse");

        // ---- Step 6: ValidOrder + LI → JoinedLineitem (keyed by orderKey) ----
        DataStream<JoinedLineitem> joinedLineitems =
            validOrders.keyBy(vo -> vo.orderKey)
                       .connect(lineitemsParsed.keyBy(li -> li.orderKey))
                       .process(new LineitemJoinFunction())
                       .name("lineitem.join");

        // ---- Step 7: write output ----
        joinedLineitems
            .map((MapFunction<JoinedLineitem, String>) jl -> {
                LocalDate orderDate = LocalDate.ofEpochDay(jl.orderDateEpochDay);
                // Output format: isInsert|orderKey|orderDate|shipPriority|revenueContribution
                return (jl.isInsert ? "+" : "-")
                    + jl.orderKey + "|"
                    + orderDate.format(DateTimeFormatter.ISO_LOCAL_DATE) + "|"
                    + jl.shipPriority + "|"
                    + String.format("%.2f", jl.revenueContribution);
            })
            .setParallelism(1)
            .writeAsText(outputPath)
            .name("sink.joinedLineitems");

        env.execute("Q3LineitemJoinTestHarness");
    }

    // ------------------------------------------------------------------------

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
            if (sign != '+' && sign != '-') return null;
            boolean isInsert = (sign == '+');

            int bar = s.indexOf('|');
            if (bar < 0) return null;

            String header = s.substring(1, bar);
            if (!header.startsWith("OR") || header.length() < 3) return null;

            long orderKey;
            try {
                orderKey = Long.parseLong(header.substring(2));
            } catch (NumberFormatException e) {
                return null;
            }

            String[] tokens = splitTokens(s.substring(bar + 1));
            if (tokens.length <= IDX_O_SHIPPRIORITY) return null;

            long custKey;
            long orderDateEpochDay;
            int shipPriority;
            try {
                custKey = Long.parseLong(tokens[IDX_O_CUSTKEY]);
                orderDateEpochDay = LocalDate.parse(tokens[IDX_O_ORDERDATE]).toEpochDay();
                shipPriority = Integer.parseInt(tokens[IDX_O_SHIPPRIORITY]);
            } catch (Exception e) {
                return null;
            }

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
        // tokens: 0 l_orderkey, 5 l_extendedprice, 6 l_discount, 10 l_shipdate
        private static final int IDX_L_ORDERKEY = 0;
        private static final int IDX_L_EXTENDEDPRICE = 5;
        private static final int IDX_L_DISCOUNT = 6;
        private static final int IDX_L_SHIPDATE = 10;

        @Override
        public Lineitem map(String line) {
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

            long lineitemKey;
            try {
                lineitemKey = Long.parseLong(header.substring(2));
            } catch (NumberFormatException e) {
                return null;
            }

            String[] tokens = splitTokens(s.substring(bar + 1));
            if (tokens.length <= IDX_L_SHIPDATE) return null;

            long orderKey;
            double extendedPrice;
            double discount;
            long shipDateEpochDay;
            try {
                orderKey = Long.parseLong(tokens[IDX_L_ORDERKEY]);
                extendedPrice = Double.parseDouble(tokens[IDX_L_EXTENDEDPRICE]);
                discount = Double.parseDouble(tokens[IDX_L_DISCOUNT]);
                shipDateEpochDay = LocalDate.parse(tokens[IDX_L_SHIPDATE]).toEpochDay();
            } catch (Exception e) {
                return null;
            }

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