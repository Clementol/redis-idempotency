import { Redis } from 'ioredis';

interface IdempotencyConfig {
  ttlSeconds: number;        // How long to remember processed keys
  lockTimeoutSeconds: number; // How long before a pending lock expires
}

class IdempotencyService {
  private redis: Redis;
  private config: IdempotencyConfig;

  constructor(redis: Redis, config?: Partial<IdempotencyConfig>) {
    this.redis = redis;
    this.config = {
      ttlSeconds: 86400,       // 24 hours default
      lockTimeoutSeconds: 300, // 5 minutes default
      ...config,
    };
  }

  /**
   * Check if idempotency key was already processed.
   * Returns the stored result if found, null if new.
   */
  async wasProcessed(key: string): Promise<string | null> {
    const result = await this.redis.get(`idem:result:${key}`);
    return result; // null = not processed, string = previous result
  }

  /**
   * Try to acquire processing lock for a key.
   * Returns true if you should proceed, false if already locked.
   */
  async acquireLock(key: string): Promise<boolean> {
    // SET NX (Only set if Not eXists) + EX (auto-expire)
    const result = await this.redis.set(
      `idem:lock:${key}`,
      'processing',
      'EX',
      this.config.lockTimeoutSeconds,
      'NX'
    );
    return result === 'OK'; // true = lock acquired, false = already locked
  }

  /**
   * Store the successful result and release the lock.
   */
  async markProcessed(key: string, result: string = 'completed'): Promise<void> {
    // Atomic: remove lock + store result + set TTL
    const pipeline = this.redis.pipeline();
    pipeline.del(`idem:lock:${key}`);
    pipeline.set(`idem:result:${key}`, result, 'EX', this.config.ttlSeconds);
    await pipeline.exec();
  }

  /**
   * Release lock on failure (so retry can happen).
   */
  async releaseLock(key: string): Promise<void> {
    await this.redis.del(`idem:lock:${key}`);
  }

  /**
   * Full idempotent execution wrapper.
   */
  async execute<T>(
    key: string,
    handler: () => Promise<T>,
  ): Promise<{ result: T | null; status: 'completed' | 'duplicate' | 'in_progress' }> {
    // 1. Check if already completed
    const existing = await this.wasProcessed(key);
    if (existing) {
      return { result: JSON.parse(existing), status: 'duplicate' };
    }

    // 2. Try to acquire processing lock
    const locked = await this.acquireLock(key);
    if (!locked) {
      return { result: null, status: 'in_progress' };
    }

    // 3. Execute the actual work
    try {
      const result = await handler();
      
      // 4. Store result
      await this.markProcessed(key, JSON.stringify(result));
      
      return { result, status: 'completed' };
    } catch (error) {
      // 5. Release lock on failure (allow retry)
      await this.releaseLock(key);
      throw error;
    }
  }
}
