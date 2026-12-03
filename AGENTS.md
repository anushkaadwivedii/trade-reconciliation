# Engineering rules

- Use decimal for prices and money.
- Keep domain rules free of I/O. Preserve the original educational example.
- Commit consumer offsets after database writes or acknowledged dead-letter publication.
- Keep simulated data seeded. Base grace periods on explicit event-time watermarks.
- Write meaningful tests for changes to domain rules and fixes.
- Keep tolerances, grace periods, and connection settings configurable.
- Use structured logging and keep credentials outside source except documented local demo credentials.
- Explain non-obvious design choices in docs/architecture.md.
- State why new dependencies are needed and use stable releases.
- Claim only measured results. Keep known limitations visible.
- Ask for missing external inputs rather than inventing real broker or C++ engine formats.
