package edu.hkust.bdt.q3;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Lineitem;
import edu.hkust.bdt.q3.model.Order;
import edu.hkust.bdt.q3.process.CustomerProcessFunction;
import edu.hkust.bdt.q3.process.LineitemProcessFunction;
import edu.hkust.bdt.q3.process.OrdersProcessFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.util.Objects;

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
    DataStream<String> inputStream =
        env.readTextFile(inputPath)
            .name("source.readTextFile")
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ZERO)
                    .withIdleness(Duration.ofSeconds(30))
                    .withTimestampAssigner((line, ts) -> 0L));

    // Split logic is kept in the main program (no separate Split ProcessFunction class).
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

    DataStream<String> customerLines = routed.getSideOutput(customerTag).name("stream.customerLines");
    DataStream<String> ordersLines = routed.getSideOutput(ordersTag).name("stream.ordersLines");
    DataStream<String> lineitemLines = routed.getSideOutput(lineitemTag).name("stream.lineitemLines");

    // The only 3 ProcessFunctions we keep: customer / orders / lineitem.
    DataStream<Customer> customers =
        customerLines.process(new CustomerProcessFunction()).name("customer.process");
    DataStream<Order> orders =
        ordersLines.process(new OrdersProcessFunction()).name("orders.process");
    DataStream<Lineitem> lineitems =
        lineitemLines.process(new LineitemProcessFunction()).name("lineitem.process");

    // To keep the job executable, we either print (debug) or attach a discarding sink.
    if (debugPrint) {
      customers.filter(Objects::nonNull).print("CUSTOMER");
      orders.filter(Objects::nonNull).print("ORDERS");
      lineitems.filter(Objects::nonNull).print("LINEITEM");
    } else {
      customers.addSink(new DiscardingSink<>()).name("sink.customers.discard");
      orders.addSink(new DiscardingSink<>()).name("sink.orders.discard");
      lineitems.addSink(new DiscardingSink<>()).name("sink.lineitems.discard");
    }

    env.execute("TPC-H Q3 - Parse Customer/Orders/Lineitem");
  }
}

