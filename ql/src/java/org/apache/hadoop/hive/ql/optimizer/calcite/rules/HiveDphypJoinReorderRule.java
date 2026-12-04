/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.hadoop.hive.ql.optimizer.calcite.rules;

import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.rules.DpHyp;
import org.apache.calcite.rel.rules.HyperGraph;
import org.apache.calcite.rel.rules.JoinToHyperGraphRule;
import org.apache.hadoop.hive.ql.optimizer.calcite.HiveRelFactories;
import org.apache.hadoop.hive.ql.optimizer.calcite.reloperators.HiveJoin;

/**
 * Reorders the joins of a {@link HyperGraph} with dynamic programming (DPhyp), when the graph has at most a given
 * number of joins.
 * <p>
 * {@link #JOIN_TO_HYPER_GRAPH} first combines a tree of inner, LEFT and FULL outer joins into a HyperGraph whose
 * edges carry the conflict rules of the outer joins. Unlike {@code JoinToMultiJoinRule}, which never combines a join
 * with an outer join, DPhyp can therefore move an inner join over a LEFT outer join below it when the inner join's
 * condition references only the preserved side: (A LEFT JOIN B) JOIN C becomes (A JOIN C) LEFT JOIN B.
 * <p>
 * Calcite's DphypJoinReorderRule limits the DP table to 127 entries (7 inputs). This rule bounds the enumeration by
 * the number of joins instead, and leaves a larger HyperGraph unchanged.
 */
public final class HiveDphypJoinReorderRule extends RelOptRule {

  /** Combines HiveJoins into HyperGraphs; semijoins and antijoins stay inputs, as for greedy join reordering. */
  public static final RelOptRule JOIN_TO_HYPER_GRAPH =
      JoinToHyperGraphRule.Config.DEFAULT
          .withOperandSupplier(b0 -> b0.operand(HiveJoin.class).inputs(
              b1 -> b1.operand(RelNode.class).anyInputs(),
              b2 -> b2.operand(RelNode.class).anyInputs()))
          .withRelBuilderFactory(HiveRelFactories.HIVE_BUILDER)
          .as(JoinToHyperGraphRule.Config.class)
          .toRule();

  private final int maxJoins;

  public HiveDphypJoinReorderRule(int maxJoins) {
    super(operand(HyperGraph.class, any()), HiveRelFactories.HIVE_BUILDER, "HiveDphypJoinReorderRule");
    this.maxJoins = maxJoins;
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    final HyperGraph hyperGraph = call.rel(0);
    if (hyperGraph.getInputs().size() - 1 > maxJoins) {
      return;
    }
    // the number of joins bounds the enumeration, so the DP table is not limited
    final DpHyp dpHyp = new DpHyp(hyperGraph, call.builder(), call.getMetadataQuery(), Integer.MAX_VALUE);
    dpHyp.startEnumerateJoin();
    final RelNode orderedJoin = dpHyp.getBestPlan();
    if (orderedJoin != null) {
      call.transformTo(orderedJoin);
    }
  }
}
