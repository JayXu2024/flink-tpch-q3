package edu.hkust.bdt.q3.process;

import edu.hkust.bdt.q3.model.Customer;
import edu.hkust.bdt.q3.model.Order;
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
 * OrdersProcessFunction (double-input, keyed):
 *
 * <ul>
 *   <li>Input #1: filtered Customer stream (contains c_custkey)
 *   <li>Input #2: raw Orders stream parsed as {@link Order} (contains o_orderkey, o_custkey, o_orderdate, o_shippriority)
 *   <li>keyBy: both streams keyed by custKey (c_custkey / o_custkey)
 * </ul>
 *
 * <p>Implements the join condition {@code c_custkey = o_custkey} under change-log (+/-) updates:
 *
 * <ol>
 *   <li>Customer arrives first: mark customer as alive, then forward future qualifying orders immediately.
 *   <li>Order arrives first: buffer the order until the matching customer becomes alive.
 *   <li>Order filter: only keep {@code o_orderdate < '1995-03-13'}.
 * </ol>
 *
 * <p>Output is an "effective orders" stream that only retains:
 * {@code o_orderkey, o_orderdate, o_shippriority} (+/- via {@code isInsert}).
 */
public class OrdersProcessFunction
    extends KeyedCoProcessFunction<Long, Customer, Order, OrdersProcessFunction.ValidOrder> {

  private static final long ORDERDATE_BEFORE_EPOCH_DAY = LocalDate.parse("1995-03-13").toEpochDay();

  /** Whether the filtered customer exists for this {@code custKey}. */
  private transient ValueState<Boolean> customerAlive;

  /** Buffer orders that arrived before we saw the matching customer insert. */
  private transient ListState<Order> pendingOrders;

  @Override
  public void open(Configuration parameters) {
    customerAlive = getRuntimeContext().getState(new ValueStateDescriptor<>("customerAlive", Boolean.class));
    pendingOrders = getRuntimeContext().getListState(new ListStateDescriptor<>("pendingOrders", Order.class));
  }

  @Override
  public void processElement1(Customer customer, Context ctx, Collector<ValidOrder> out) throws Exception {
    if (customer == null) {
      return;
    }

    if (customer.isInsert) {
      // 1) Customer first: customer becomes alive => release buffered qualifying orders.
      customerAlive.update(true);
      for (Order o : pendingOrders.get()) {
        emitIfQualifies(o, out);
      }
      pendingOrders.clear();
    } else {
      // Customer delete: clear buffer and block until next insert.
      customerAlive.update(false);
      pendingOrders.clear();
    }
  }

  @Override
  public void processElement2(Order order, Context ctx, Collector<ValidOrder> out) throws Exception {
    if (order == null) {
      return;
    }

    // 3) Filter order by date (WHERE clause).
    if (!(order.orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY)) {
      return;
    }

    Boolean alive = customerAlive.value();
    if (alive != null && alive) {
      // Customer already alive => forward directly.
      emitIfQualifies(order, out);
    } else {
      // 2) Order first: buffer until customer insert.
      // Defensive copy: the job enables object reuse; keep state values isolated.
      pendingOrders.add(
          new Order(order.isInsert, order.orderKey, order.custKey, order.orderDateEpochDay, order.shipPriority));
    }
  }

  private static void emitIfQualifies(Order o, Collector<ValidOrder> out) {
    if (o == null) {
      return;
    }
    if (!(o.orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY)) {
      return;
    }
    out.collect(new ValidOrder(o.isInsert, o.orderKey, o.orderDateEpochDay, o.shipPriority));
  }

  /** Minimal order record for downstream processing. */
  public static class ValidOrder implements Serializable {
    public boolean isInsert;
    public long orderKey;
    public long orderDateEpochDay;
    public int shipPriority;

    public ValidOrder() {}

    public ValidOrder(boolean isInsert, long orderKey, long orderDateEpochDay, int shipPriority) {
      this.isInsert = isInsert;
      this.orderKey = orderKey;
      this.orderDateEpochDay = orderDateEpochDay;
      this.shipPriority = shipPriority;
    }

    @Override
    public String toString() {
      return "ValidOrder{"
          + "isInsert="
          + isInsert
          + ", orderKey="
          + orderKey
          + ", orderDateEpochDay="
          + orderDateEpochDay
          + ", shipPriority="
          + shipPriority
          + '}';
    }
  }
}

