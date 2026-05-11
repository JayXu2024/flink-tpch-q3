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
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

/**
 * TPC-H Q3 full pipeline:
 *
 * <pre>
 * SELECT l_orderkey, o_orderdate, o_shippriority, SUM(l_extendedprice * (1 - l_discount)) AS revenue
 * FROM orders, customer, lineitem
 * WHERE c_custkey = o_custkey
 *   AND l_orderkey = o_orderkey
 *   AND c_mktsegment = 'AUTOMOBILE'
 *   AND o_orderdate <  '1995-03-13'
 *   AND l_shipdate   > '1995-03-13'
 * GROUP BY l_orderkey, o_orderdate, o_shippriority
 * </pre>
 *
 * <p>Usage:
 * <pre>
 * flink run target/flink-tpch-q3-1.0.0.jar \
 *   --input  input_data_all.csv \
 *   --output q3_result.csv
 * </pre>
 */
public class Q3FlinkJob {

  public static void main(String[] args) throws Exception {
    final ParameterTool params = ParameterTool.fromArgs(args);
    final String inputPath  = params.get("input",  "input_data_all.csv");
    final String outputPath = params.get("output", "q3_result.csv");
    final int parallelism   = params.getInt("parallelism", 1);

    final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.getConfig().enableObjectReuse();
    env.setParallelism(parallelism);

    // ---- Step 0: read mixed CSV, route to typed side-outputs ----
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

    // ---- Step 1: CU → filter(AUTOMOBILE) ----
    DataStream<Customer> customers =
        customerLines.process(new CustomerProcessFunction()).name("customer.process");

    // ---- Step 2: OR parse ----
    DataStream<Order> ordersParsed =
        ordersLines
            .map(new OrderParseMapFunction())
            .filter(o -> o != null)
            .name("orders.parse");

    // ---- Step 3: CU + OR → ValidOrder (keyed by custKey) ----
    DataStream<ValidOrder> validOrders =
        customers.keyBy(c -> c.custKey)
                .connect(ordersParsed.keyBy(o -> o.custKey))
                .process(new OrdersProcessFunction())
                .name("orders.customerJoin");

    // ---- Step 4: LI parse ----
    DataStream<Lineitem> lineitemsParsed =
        lineitemLines
            .map(new LineitemParseMapFunction())
            .filter(li -> li != null)
            .name("lineitem.parse");

    // ---- Step 5: ValidOrder + LI → JoinedLineitem (keyed by orderKey) ----
    DataStream<JoinedLineitem> joinedLineitems =
        validOrders.keyBy(vo -> vo.orderKey)
                   .connect(lineitemsParsed.keyBy(li -> li.orderKey))
                   .process(new LineitemJoinFunction())
                   .name("lineitem.join");

    // ---- Step 6: JoinedLineitem → OrderRevenue (GROUP BY orderKey, SUM revenue) ----
    DataStream<OrderRevenue> aggregated =
        joinedLineitems.keyBy(jl -> jl.orderKey)
                       .process(new AggregationFunction())
                       .name("aggregation");

    // ---- Step 7: sink the final result ----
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
        .writeAsText(outputPath)
        .name("sink.q3Result");

    // Discard intermediate streams
    customers.addSink(new DiscardingSink<>()).name("sink.customers.discard");
    lineitemLines.addSink(new DiscardingSink<>()).name("sink.lineitemLines.discard");

    env.execute("TPC-H Q3 - Full Pipeline");
  }

  // -------------------------------------------------------------------------

  private static class Router extends org.apache.flink.streaming.api.functions.ProcessFunction<String, String> {
    private final OutputTag<String> customerTag;
    private final OutputTag<String> ordersTag;
    private final OutputTag<String> lineitemTag;

    Router(OutputTag<String> customerTag, OutputTag<String> ordersTag, OutputTag<String> lineitemTag) {
      this.customerTag = customerTag;
      this.ordersTag = ordersTag;
      this.lineitemTag = lineitemTag;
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
      if (header.startsWith("CU")) {
        ctx.output(customerTag, s);
      } else if (header.startsWith("OR")) {
        ctx.output(ordersTag, s);
      } else if (header.startsWith("LI")) {
        ctx.output(lineitemTag, s);
      }
    }
  }

  /** Parses OR raw lines into {@link Order}. Mirrors the logic from {@link Q3FlinkJob#main}. */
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
      try { orderKey = Long.parseLong(header.substring(2)); } catch (NumberFormatException e) { return null; }
      String[] tokens = splitTokens(s.substring(bar + 1));
      if (tokens.length <= IDX_O_SHIPPRIORITY) return null;
      long custKey, orderDateEpochDay;
      int shipPriority;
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

  /** Parses LI raw lines into {@link Lineitem}. No date filter here — applied inside {@link LineitemJoinFunction}. */
  public static class LineitemParseMapFunction implements MapFunction<String, Lineitem> {
    // tokens after "+LInnnn|": 0=l_orderkey, 5=l_extendedprice, 6=l_discount, 10=l_shipdate
    private static final int IDX_L_ORDERKEY      = 0;
    private static final int IDX_L_EXTENDEDPRICE = 5;
    private static final int IDX_L_DISCOUNT      = 6;
    private static final int IDX_L_SHIPDATE      = 10;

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
      try { Long.parseLong(header.substring(2)); } catch (NumberFormatException e) { return null; }
      String[] tokens = splitTokens(s.substring(bar + 1));
      if (tokens.length <= IDX_L_SHIPDATE) return null;
      long orderKey;
      double extendedPrice, discount;
      long shipDateEpochDay;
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
