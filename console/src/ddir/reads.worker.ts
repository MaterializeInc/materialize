// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Bag, Delta } from "./bag";
import { serve } from "./worker";

serve<{ id: number; batch?: Delta[] }>((module) => {
  const bags = new Map<number, Bag>();
  return {
    advance({ id, batch }) {
      if (!batch) {
        bags.delete(id);
        return { id };
      }
      const first = !bags.has(id);
      const bag = bags.get(id) ?? new Bag(module);
      bags.set(id, bag);
      const changed = batch.length > 0 && bag.apply(batch);
      return { id, rows: first || changed ? bag.snapshot() : undefined };
    },
  };
});
