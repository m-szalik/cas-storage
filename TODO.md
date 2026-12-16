# TODO

1. Compact `store.db`: the file never shrinks (bbolt reuses freed pages but does not give them
   back). Offline (`cas-storage compact`) or at start when free pages pass e.g. 50% of the file;
   bbolt cannot compact a database in use.
