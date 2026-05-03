package edu.hkust.bdt.q3.model;

import java.io.Serializable;

public class Customer implements Serializable {
  public boolean isInsert;
  public long custKey;
  public String mktSegment;

  public Customer() {}

  public Customer(boolean isInsert, long custKey, String mktSegment) {
    this.isInsert = isInsert;
    this.custKey = custKey;
    this.mktSegment = mktSegment;
  }

  @Override
  public String toString() {
    return "Customer{" + "isInsert=" + isInsert + ", custKey=" + custKey + ", mktSegment='" + mktSegment + '\'' + '}';
  }
}

