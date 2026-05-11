package edu.hkust.bdt.q3.process;

import edu.hkust.bdt.q3.process.LineitemJoinFunction.JoinedLineitem;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.io.Serializable;

/**
 * AggregationFunction (keyed single-input):
 *
 * <ul>
 *   <li>Input: {@link JoinedLineitem} stream from {@link LineitemJoinFunction}
 *   <li>keyBy: orderKey (l_orderkey)
 *   <li>Output: emits one row per JoinedLineitem with running SUM(revenue)
 * </ul>
 *
 * <p>Groups by {@code (l_orderkey, o_orderdate, o_shippriority)} and computes:
 * {@code SUM(l_extendedprice * (1 - l_discount))} incrementally — each JoinedLineitem
 * updates the running total and emits the current accumulated revenue.
 *
 * <p>The <b>final</b> TPC-H Q3 result for each orderKey is the <b>last</b> emission
 * (where revenue is the complete sum). For a clean end-of-stream output, use
 * {@link edu.hkust.bdt.q3.Q3FinalResult} instead.
 */
public class AggregationFunction
    extends KeyedProcessFunction<Long, JoinedLineitem, AggregationFunction.OrderRevenue> {

  private transient ValueState<Double> runningRevenue;
  private transient ValueState<OrderMetadata> orderMetadata;

  @Override
  public void open(Configuration parameters) {
    runningRevenue = getRuntimeContext().getState(
        new ValueStateDescriptor<>("runningRevenue", Double.class));
    orderMetadata = getRuntimeContext().getState(
        new ValueStateDescriptor<>("orderMetadata", OrderMetadata.class));
  }

  @Override
  public void processElement(JoinedLineitem input, Context ctx, Collector<OrderRevenue> out)
      throws Exception {
    if (input == null) return;

    Double current = runningRevenue.value();
    if (current == null) current = 0.0;

    if (input.isInsert) {
      runningRevenue.update(current + input.revenueContribution);
    } else {
      runningRevenue.update(0.0);
    }

    if (orderMetadata.value() == null) {
      orderMetadata.update(new OrderMetadata(input.orderDateEpochDay, input.shipPriority));
    }

    OrderRevenue result = new OrderRevenue(
        input.orderKey,
        orderMetadata.value().orderDateEpochDay,
        orderMetadata.value().shipPriority,
        runningRevenue.value());
    out.collect(result);
  }

  public static class OrderRevenue implements Serializable {
    public long orderKey;
    public long orderDateEpochDay;
    public int shipPriority;
    public double revenue;

    public OrderRevenue() {}

    public OrderRevenue(long orderKey, long orderDateEpochDay, int shipPriority, double revenue) {
      this.orderKey = orderKey;
      this.orderDateEpochDay = orderDateEpochDay;
      this.shipPriority = shipPriority;
      this.revenue = revenue;
    }

    @Override
    public String toString() {
      return "OrderRevenue{"
          + "orderKey=" + orderKey
          + ", orderDateEpochDay=" + orderDateEpochDay
          + ", shipPriority=" + shipPriority
          + ", revenue=" + revenue
          + '}';
    }
  }

  private static class OrderMetadata implements Serializable {
    public long orderDateEpochDay;
    public int shipPriority;

    public OrderMetadata() {}

    public OrderMetadata(long orderDateEpochDay, int shipPriority) {
      this.orderDateEpochDay = orderDateEpochDay;
      this.shipPriority = shipPriority;
    }
  }
}