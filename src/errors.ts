/**
 * Custom error types for non-retryable failures.
 * Temporal should not automatically retry these.
 */

/**
 * Configuration validation error — indicates missing or invalid parameters.
 * Retrying is pointless because configuration will not change mid-run.
 */
export class InvalidConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidConfigError';
    Object.setPrototypeOf(this, InvalidConfigError.prototype);
  }
}

/**
 * Authentication/authorization error — invalid credentials.
 * Retrying will not help: credentials remain the same while the workflow runs.
 */
export class AuthError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'AuthError';
    Object.setPrototypeOf(this, AuthError.prototype);
  }
}

/**
 * Hard rate-limit error — the account hit provider limits.
 * Requires manual intervention or a long delay; immediate retries are useless.
 */
export class RateLimitHardError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'RateLimitHardError';
    Object.setPrototypeOf(this, RateLimitHardError.prototype);
  }
}

/**
 * Invalid blockchain address.
 * Retrying will not fix the address format.
 */
export class InvalidAddressError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'InvalidAddressError';
    Object.setPrototypeOf(this, InvalidAddressError.prototype);
  }
}

/**
 * Data validation error — malformed or unexpected data payload.
 * Retrying will not change the data.
 */
export class DataValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'DataValidationError';
    Object.setPrototypeOf(this, DataValidationError.prototype);
  }
}
