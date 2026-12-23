export declare const db: {
  main: {
    init(): void;
    /**
     * Closes every open database, rolling back open transactions, and waits for opens in progress to close those too.
     * Opens that start later are left alone. Await it before reloading the renderer and before quitting.
     */
    closeAll(): Promise<void>;
  };
};
