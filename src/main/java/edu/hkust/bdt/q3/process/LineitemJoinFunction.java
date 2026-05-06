package edu.hkust.bdt.q3.process;

import edu.hkust.bdt.q3.model.Lineitem;
import edu.hkust.bdt.q3.process.OrdersProcessFunction.ValidOrder;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.io.Serializable;
import java.time.LocalDate;

/**
 * LineitemJoinFunction (double-input, keyed):
 *
 * <ul>
 *   <li>Input #1: filtered Orders stream ({@link ValidOrder}, contains o_orderkey, o_orderdate, o_shippriority)
 *   <li>Input #2: raw Lineitem stream ({@link Lineitem}, contains l_orderkey, l_extendedprice, l_discount, l_shipdate)
 *   <li>keyBy: both streams keyed by orderKey (o_orderkey / l_orderkey)
 * </ul>
 *
 * <p>Implements the join condition {@code o_orderkey = l_orderkey} under change-log (+/-) updates:
 *
 * <ol>
 *   <li>Order arrives first: store order in state, forward future qualifying lineitems immediately.
 *   <li>Lineitem arrives first: buffer the lineitem until the matching order arrives.
 *   <li>Lineitem filter: only keep {@code l_shipdate > '1995-03-13'}.
 * </ol>
 *
 * <p>Output retains:
 * {@code o_orderkey, o_orderdate, o_shippriority, l_extendedprice, l_discount, isInsert}.
 */
public class LineitemJoinFunction
    extends KeyedCoProcessFunction<Long, ValidOrder, Lineitem, LineitemJoinFunction.JoinedLineitem> {

  private static final long SHIPDATE_AFTER_EPOCH_DAY = LocalDate.parse("1995-03-13").toEpochDay();

  /** The latest qualifying order insert seen for this orderKey. */
  private transient ValueState<ValidOrder> orderState;

  /** Buffer lineitems that arrived before the matching order insert. */
  private transient ListState<Lineitem> pendingLineitems;

  @Override
  public void open(Configuration parameters) {
    orderState = getRuntimeContext().getState(new ValueStateDescriptor<>("orderState", ValidOrder.class));
    pendingLineitems = getRuntimeContext().getListState(new ListStateDescriptor<>("pendingLineitems", Lineitem.class));
  }

  @Override
  public void processElement1(ValidOrder order, Context ctx, Collector<JoinedLineitem> out) throws Exception {
    if (order == null) {
      return;
    }

    if (order.isInsert) {
      // Order first: store order, then emit all buffered qualifying lineitems.
      orderState.update(order);
      for (Lineitem li : pendingLineitems.get()) {
        if (li.shipDateEpochDay > SHIPDATE_AFTER_EPOCH_DAY) {
          out.collect(toJoined(order, li));
        }
      }
      pendingLineitems.clear();
    } else {
      // Order delete: clear buffer and block until next order insert.
      orderState.update(null);
      pendingLineitems.clear();
    }
  }

  @Override
  public void processElement2(Lineitem lineitem, Context ctx, Collector<JoinedLineitem> out) throws Exception {
    if (lineitem == null) {
      return;
    }

    // Filter by shipdate: l_shipdate > '1995-03-13'
    if (!(lineitem.shipDateEpochDay > SHIPDATE_AFTER_EPOCH_DAY)) {
      return;
    }

    ValidOrder order = orderState.value();
    if (order != null) {
      // Order already received => emit directly.
      out.collect(toJoined(order, lineitem));
    } else {
      // Lineitem first: buffer until order insert.
      pendingLineitems.add(lineitem);
    }
  }

  private static JoinedLineitem toJoined(ValidOrder order, Lineitem li) {
    return new JoinedLineitem(
        li.isInsert,
        li.orderKey,
        order.orderDateEpochDay,
        order.shipPriority,
        li.revenueContribution);
  }

  /** Joined lineitem record carrying both order and lineitem fields. */
  public static class JoinedLineitem implements Serializable {
    public boolean isInsert;
    public long orderKey;
    public long orderDateEpochDay; // from Orders
    public int shipPriority;       // from Orders
    public double revenueContribution; // l_extendedprice * (1 - l_discount), from Lineitem

    public JoinedLineitem() {}

    public JoinedLineitem(boolean isInsert, long orderKey, long orderDateEpochDay,
                          int shipPriority, double revenueContribution) {
      this.isInsert = isInsert;
      this.orderKey = orderKey;
      this.orderDateEpochDay = orderDateEpochDay;
      this.shipPriority = shipPriority;
      this.revenueContribution = revenueContribution;
    }

    @Override
    public String toString() {
      return "JoinedLineitem{"
          + "isInsert=" + isInsert
          + ", orderKey=" + orderKey
          + ", orderDateEpochDay=" + orderDateEpochDay
          + ", shipPriority=" + shipPriority
          + ", revenueContribution=" + revenueContribution
          + '}';
    }
  }
}