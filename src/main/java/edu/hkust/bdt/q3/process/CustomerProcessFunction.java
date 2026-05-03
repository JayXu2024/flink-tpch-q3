package edu.hkust.bdt.q3.process;

import edu.hkust.bdt.q3.model.Customer;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Customer branch for TPC-H Q3:
 *
 * <pre>
 * WHERE c_mktsegment = 'AUTOMOBILE'
 * </pre>
 *
 * Input is customer raw lines like:
 * +CU1|Customer#...|...|...|...|...|AUTOMOBILE|...|
 */
public class CustomerProcessFunction extends ProcessFunction<String, Customer> {

  // Debugging prints inside operators can be noisy; keep it switchable here.
  private static final boolean DEBUG_IO = true;

  // After the first header column (+CUxxx), the remaining tokens are:
  // 0 c_name, 1 c_address, 2 c_nationkey, 3 c_phone, 4 c_acctbal, 5 c_mktsegment, 6 c_comment
  private static final int IDX_C_MKTSEGMENT = 5;

  private static final String SEGMENT_FILTER = "AUTOMOBILE";

  @Override
  public void processElement(String line, Context ctx, Collector<Customer> out) {
    if (line == null) {
      return;
    }

    String s = line.trim();
    if (s.isEmpty() || s.length() < 4) {
      return;
    }

    if (DEBUG_IO) {
      System.out.println("[CustomerProcessFunction][IN ] " + s);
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

    String header = s.substring(1, bar); // CU123...
    if (!header.startsWith("CU") || header.length() < 3) {
      return;
    }

    long custKey;
    try {
      custKey = Long.parseLong(header.substring(2));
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

    if (tokens.length <= IDX_C_MKTSEGMENT) {
      return;
    }

    String seg = tokens[IDX_C_MKTSEGMENT];
    if (seg == null || !seg.equals(SEGMENT_FILTER)) {
      return;
    }

    Customer customer = new Customer(isInsert, custKey, seg);
    if (DEBUG_IO) {
      System.out.println("[CustomerProcessFunction][OUT] " + customer);
    }
    out.collect(customer);
  }
}

