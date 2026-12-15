/** Branch on the code without parsing the human-readable diagnostic. */
export class ProminConfigurationError extends Error {
  readonly _tag = "ProminConfigurationError";
  constructor(
    readonly code:
      | "invalid_name"
      | "duplicate_registration"
      | "unknown_registration"
      | "missing_model"
      | "invalid_limit"
      | "conflicting_runtime",
    message: string,
  ) {
    super(message);
    this.name = "ProminConfigurationError";
  }
}
