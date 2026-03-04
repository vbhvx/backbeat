/** The caller's lease token no longer matches: the lease expired and another worker may own the job. */
export class LeaseLost extends Error {
  readonly code = "LEASE_LOST";
  constructor(readonly jobId: string) {
    super(`lease lost for job ${jobId}`);
    this.name = "LeaseLost";
  }
}

/** Throw from a handler to dead-letter the job at once, without using the remaining attempts. */
export class PermanentError extends Error {
  readonly code = "PERMANENT";
  constructor(message: string) {
    super(message);
    this.name = "PermanentError";
  }
}

export class NotFound extends Error {
  readonly code = "NOT_FOUND";
  constructor(what: string) {
    super(`${what} not found`);
    this.name = "NotFound";
  }
}

export class InvalidState extends Error {
  readonly code = "INVALID_STATE";
  constructor(message: string) {
    super(message);
    this.name = "InvalidState";
  }
}

export class ValidationError extends Error {
  readonly code = "VALIDATION";
  constructor(message: string) {
    super(message);
    this.name = "ValidationError";
  }
}
