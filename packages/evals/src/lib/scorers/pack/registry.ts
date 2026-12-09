// The pack's factories by spec kind — what `resolveScorerSpec` builds from JSON.

import type { PackScorerSpecKind } from "../../suite/types.ts";
import type { Scorer } from "../../types.ts";
import { answerRelevancy } from "./answer-relevancy.ts";
import { bias } from "./bias.ts";
import { faithfulness } from "./faithfulness.ts";
import { hallucination } from "./hallucination.ts";
import type { PackScorerConfig } from "./shared.ts";
import { toolCallAccuracy } from "./tool-call-accuracy.ts";
import { toxicity } from "./toxicity.ts";

export const PACK_SCORERS: Readonly<
  Record<PackScorerSpecKind, (config: PackScorerConfig) => Scorer>
> = {
  faithfulness,
  hallucination,
  answerRelevancy,
  toxicity,
  bias,
  toolCallAccuracy,
};
