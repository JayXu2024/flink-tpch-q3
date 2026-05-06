package edu.hkust.bdt.q3;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Order;
import edu.hkust.bdt.q3.process.CustomerProcessFunction;
import edu.hkust.bdt.q3.process.OrdersProcessFunction;
import edu.hkust.bdt.q3.process.OrdersProcessFunction.ValidOrder;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.ConnectedStreams;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.time.LocalDate;

public class Q3FlinkJob {

  public static void main(String[] args) throws Exception {
    final ParameterTool params = ParameterTool.fromArgs(args);
    final String inputPath = params.get("input", "input_data_all.csv");
    final boolean debugPrint = params.getBoolean("debug", false);
    final int parallelism = params.getInt("parallelism", 1);

    final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.getConfig().enableObjectReuse();
    env.setParallelism(parallelism);

    // Step 0: read the mixed change-log file as raw lines.
    // Each line begins with:
    // - '+' (insert) or '-' (delete)
    // - record type prefix: CU / OR / LI
    DataStream<String> inputStream =
        env.readTextFile(inputPath)
            .name("source.readTextFile")
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ZERO)
                    .withIdleness(Duration.ofSeconds(30))
                    .withTimestampAssigner((line, ts) -> 0L));

    // Step 1: split the mixed stream into 3 typed raw-line streams via side outputs.
    final OutputTag<String> customerTag = new OutputTag<>("customer-lines") {};
    final OutputTag<String> ordersTag = new OutputTag<>("orders-lines") {};
    final OutputTag<String> lineitemTag = new OutputTag<>("lineitem-lines") {};

    SingleOutputStreamOperator<String> routed =
        inputStream
            .process(
                new org.apache.flink.streaming.api.functions.ProcessFunction<String, String>() {
                  @Override
                  public void processElement(String line, Context ctx, org.apache.flink.util.Collector<String> out) {
                    if (line == null) {
                      return;
                    }
                    String s = line.trim();
                    if (s.isEmpty() || s.length() < 4) {
                      return;
                    }
                    char sign = s.charAt(0);
                    if (sign != '+' && sign != '-') {
                      return;
                    }
                    int bar = s.indexOf('|');
                    if (bar < 0) {
                      return;
                    }
                    String header = s.substring(1, bar); // CUxxx / ORxxx / LIxxx
                    if (header.startsWith("CU")) {
                      ctx.output(customerTag, s);
                    } else if (header.startsWith("OR")) {
                      ctx.output(ordersTag, s);
                    } else if (header.startsWith("LI")) {
                      ctx.output(lineitemTag, s);
                    }
                  }
                })
            .name("router.splitByType");

    DataStream<String> customerLines = routed.getSideOutput(customerTag);
    DataStream<String> ordersLines = routed.getSideOutput(ordersTag);
    DataStream<String> lineitemLines = routed.getSideOutput(lineitemTag);

    // Step 2 (Customer PF): parse CU lines to Customer objects and apply:
    // WHERE c_mktsegment = 'AUTOMOBILE'
    DataStream<Customer> customers =
        customerLines.process(new CustomerProcessFunction()).name("customer.process");

    // Step 3 (Orders parse): parse OR lines to Order objects and apply:
    // (no filter here; filter is applied inside OrdersProcessFunction)
    DataStream<Order> ordersParsed =
        ordersLines
            .map(new OrderParseMapFunction())
            .name("orders.parse")
            .filter(o -> o != null)
            .name("orders.filterNotNull");

    // Step 4 (Join stage): implement the join condition:
    // c_custkey = o_custkey
    // using KeyedCoProcessFunction keyed by custKey. This is where the customer stream and the
    // orders stream "meet".
    ConnectedStreams<Customer, Order> connected =
        customers.keyBy(c -> c.custKey).connect(ordersParsed.keyBy(o -> o.custKey));
    DataStream<ValidOrder> validOrders =
        connected.process(new OrdersProcessFunction()).name("orders.customerJoin");

    // To keep the job executable, we either print (debug) or attach a discarding sink.
    if (debugPrint) {
      customers.print("CUSTOMER");
      validOrders.print("VALID_ORDERS");
      lineitemLines.addSink(new DiscardingSink<>()).name("sink.lineitemLines.discard");
    } else {
      customers.addSink(new DiscardingSink<>()).name("sink.customers.discard");
      validOrders.addSink(new DiscardingSink<>()).name("sink.validOrders.discard");
      lineitemLines.addSink(new DiscardingSink<>()).name("sink.lineitemLines.discard");
    }

    env.execute("TPC-H Q3 - Customer -> Orders (KeyedCoProcessFunction)");
  }

  /**
   * Parses a single orders raw line into {@link Order}.
   *
   * <p>Returns {@code null} if:
   * - the line is not an OR record
   * - the schema doesn't match the expected TPC-H orders layout
   *
   * <p>Note: the SQL filter {@code o_orderdate < 1995-03-13} is applied inside {@link OrdersProcessFunction}.
   */
  public static class OrderParseMapFunction implements MapFunction<String, Order> {
    private static final int IDX_O_CUSTKEY = 0;
    private static final int IDX_O_ORDERDATE = 3;
    private static final int IDX_O_SHIPPRIORITY = 6;

    @Override
    public Order map(String line) {
      if (line == null) {
        return null;
      }
      String s = line.trim();
      if (s.isEmpty() || s.length() < 4) {
        return null;
      }

      char sign = s.charAt(0);
      boolean isInsert;
      if (sign == '+') {
        isInsert = true;
      } else if (sign == '-') {
        isInsert = false;
      } else {
        return null;
      }

      int bar = s.indexOf('|');
      if (bar < 0) {
        return null;
      }

      String header = s.substring(1, bar); // OR123...
      if (!header.startsWith("OR") || header.length() < 3) {
        return null;
      }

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

      if (tokens.length <= IDX_O_SHIPPRIORITY) {
        return null;
      }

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

