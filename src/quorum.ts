export function majority(calls: Promise<boolean>[], needed: number): Promise<boolean> {
  return new Promise((resolve) => {
    let possible = calls.length;
    if (needed === 0) resolve(true);
    if (needed > possible) resolve(false);
    for (const call of calls)
      void call
        .catch(() => false)
        .then((ok) => {
          if (ok && --needed === 0) resolve(true);
          if (--possible < needed) resolve(false);
        });
  });
}
