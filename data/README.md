# Sample data

Run `python scripts/generate_data.py` (or `make seed`) to generate the three daily CSV files.

They deliberately include:
- repeated transaction IDs across files, including a later ingested version;
- malformed decimal amount;
- missing customer and transaction IDs;
- invalid timestamp;
- non-positive amount;
- old event-time transactions arriving in a later file;
- an intra-file duplicate.

The sample dates are fixed for reproducibility; processing timestamps are generated at runtime.
