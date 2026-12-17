export declare const db: {
  main: {
    init(): void;
    /** Closes every open database, rolling back open transactions. Call before reloading the renderer. */
    closeAll(): Promise<void>;
  };
};
