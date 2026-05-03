package edu.hkust.bdt.q3.process;

import edu.hkust.bdt.q3.model.Order;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.time.LocalDate;

/**
 * Orders branch for TPC-H Q3:
 *
 * <pre>
 * AND o_orderdate &lt; date '1995-03-13'
 * </pre>
 *
 * Input is orders raw lines like:
 * +OR1|3691|O|194029.55|1996-01-02|5-LOW|Clerk#...|0|...|
 */
public class OrdersProcessFunction extends ProcessFunction<String, Order> {

  // After the first header column (+ORxxx), the remaining tokens are:
  // 0 o_custkey, 1 o_orderstatus, 2 o_totalprice, 3 o_orderdate, 4 o_orderpriority,
  // 5 o_clerk, 6 o_shippriority, 7 o_comment
  private static final int IDX_O_CUSTKEY = 0;
  private static final int IDX_O_ORDERDATE = 3;
  private static final int IDX_O_SHIPPRIORITY = 6;

  private static final long ORDERDATE_BEFORE_EPOCH_DAY = LocalDate.parse("1995-03-13").toEpochDay();

  @Override
  public void processElement(String line, Context ctx, Collector<Order> out) {
    if (line == null) {
      return;
    }
    String s = line.trim();
    if (s.isEmpty() || s.length() < 4) {
      return;
    }

    char sign = s.charAt(0);
    boolean isInsert;
    if (sign == '+') {
      isInsert = true;
    } else if (sign == '-') {
      isInsert = false;
    } else {
      return;
    }

    int bar = s.indexOf('|');
    if (bar < 0) {
      return;
    }

    String header = s.substring(1, bar); // OR123...
    if (!header.startsWith("OR") || header.length() < 3) {
      return;
    }

    long orderKey;
    try {
      orderKey = Long.parseLong(header.substring(2));
    } catch (NumberFormatException ex) {
      return;
    }

    String rest = s.substring(bar + 1);
    String[] tokens = rest.split("\\|", -1);
    if (tokens.length > 0 && tokens[tokens.length - 1].isEmpty()) {
      String[] trimmed = new String[tokens.length - 1];
      System.arraycopy(tokens, 0, trimmed, 0, trimmed.length);
      tokens = trimmed;
    }

    if (tokens.length <= IDX_O_SHIPPRIORITY) {
      return;
    }

    long custKey;
    long orderDateEpochDay;
    int shipPriority;
    try {
      custKey = Long.parseLong(tokens[IDX_O_CUSTKEY]);
      orderDateEpochDay = LocalDate.parse(tokens[IDX_O_ORDERDATE]).toEpochDay();
      shipPriority = Integer.parseInt(tokens[IDX_O_SHIPPRIORITY]);
    } catch (Exception ex) {
      return;
    }

    if (!(orderDateEpochDay < ORDERDATE_BEFORE_EPOCH_DAY)) {
      return;
    }

    out.collect(new Order(isInsert, orderKey, custKey, orderDateEpochDay, shipPriority));
  }
}

