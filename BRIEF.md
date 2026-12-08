# Data Engineer Technical Assessment 2026

Source: `DE_Technical_Assesment_-_Data_Engineer_2026.xlsx` (column A = brief; column B = author notes).

## Criteria ID legend

| Brief item | ID |
|---|---|
| Schema enforcement | 1.1 |
| Invalid record handling | 1.2 |
| Duplicate removal using a defined business key | 1.3 |
| Data-type validation | 1.4 |
| Timestamp standardisation | 1.5 |
| Incremental processing | 1.6 |
| Writing to a Delta target | 1.7 |
| Handling late-arriving data | 1.8 |
| If today's pipeline is accidentally executed twice… | 1.9 |
| Ingestion mechanism | 2.1 |
| File detection/orchestration | 2.2 |
| Schema evolution | 2.3 |
| Duplicate detection | 2.4 |
| Data contracts | 2.5 |
| Reprocessing | 2.6 |
| Failure recovery | 2.7 |
| SLA monitoring | 2.8 |
| Reconciliation | 2.9 |
| CI/CD | 2.10 |
| Alerting | 2.11 |
| Data access layers | 3.1 |
| Role-based IAM with PII tags | 3.2 |
| Time-bound elevated access | 3.3 |
| Deterministic PII gate (Presidio) | 3.4 |
| Export options with audit log | 3.5 |
| AI-agent fallback for unstructured text | 3.6 |
| Partner sharing via data contracts | 3.7 |
| Secrets store and SSO attribution | 3.8 |
| Data-quality controls (implemented via 1.2 / 2.3 / 2.5 / 2.9) | 3.9 |

---

## 1. Python / PySpark Engineering

A daily transaction file arrives in  object storage. Files may contain duplicates, malformed records and late-arriving transactions. (No need to write an essay on each point.

Build a PySpark transformation that produces a clean transaction dataset.
Your pseudocode or working PySpark must cover the following:

- Schema enforcement
- Invalid record handling
- Duplicate removal using a defined business key
- Data-type validation
- Timestamp standardisation
- Incremental processing
- Writing to a Delta target
- Handling late-arriving data

If today's pipeline is accidentally executed twice, how do you guarantee that the target remains correct?

### Author notes (column B)

> Do full setup repo and push to my personal Github and make it public so that I can share with the team. This should be built with PySpark, Duck DB/Postgres, use a Make and/or Docker compose to stand up an environment where the pipeline will run. Project structure will also include a data directory with dataset(s) that talk to the scenarios that have been put forth.

---

## 2. Pipeline & Integration Design

A partner sends 20 million transaction records daily. The data must be available for loyalty processing by 06:00. Occasionally files arrive late, contain duplicates or have schema changes.

Design the pipeline that should address the following:

- Ingestion mechanism
- File detection/orchestration
- Schema evolution
- Duplicate detection
- Data contracts
- Reprocessing
- Failure recovery
- SLA monitoring
- Reconciliation
- CI/CD
- Alerting

### Author notes (column B)

> Instead of having the people be triggered based on time, it would be better to have it be event-driven, to limit pipeline failures caused by data unavailability. If the data is not there by 6:00 - an alert is made to the provider and internal data owner as this would be a breach of the SLA.

> Draw a flow diagram for this. Will use AWS services to make the solutions practical and implementable but the design can also work with services provided by non-AWS providers. I am aware that the Data team at X bigly uses Databricks which I am quite novice in but I wanted to put forth a design with technologies that I have experience and expertise in.
>
> Solution design:

---

## 3. Data Quality, Governance & Security

Customer and transaction data contains personally identifiable information and is shared between internal platforms and an external partner.

Design the controls you would implement from ingestion through consumption. Connect technical controls to trust and compliance, rather than treating governance as a separate governance-team responsibility.

### Author notes (column B)

> * Add picture from Miro on the data access layers.
> * Also mention having an elevate process where people who may need PII access for example customer support or.... can ask for elevated access giving reasons why they need access and upon approval be given access to the data they need for a limited amount of time.
> *
> * Implement PII gate that perform scans data on the data to find any PII in a deterministic manner using an open-source library like Presidio. I have contributed South African specific recognizers to the project ([nine SA predefined recognizers](https://github.com/data-privacy-stack/presidio/pull/2069); earlier [ZA ID number recognizer](https://github.com/data-privacy-stack/presidio/pull/2064)). Since the library is open-source, one can contribute recognizers for that are not currently support by the library. The gate could give following 3 options for handling PII just before sharing it:
> 1. Anonymised
> 2. Masked
> 3. Original
> The selected export option will be logged for audit purposes. In cases where the deterministic checks fail (which happens a lot when working with free-text/unstructured data), a specialised PII AI agent could be employed to perform the data masking or anonymisation. Something to note is that this agent would have to be secured (self-hosted to ensure that the data does leave the company's environment) or have DPAs with the provider that clearly state how the data consumed by the agent is used, to ensure that PII is handled aligns with Dischem's data security controls and POPIA.
> * Sharing of data with external partners would be controlled by an agreed upon data contracts with the schemas specfiying what what fields and their PII tagging are shared with the external party. This would be purely deterministic as the PII would be known in advance.
> * Internally, the identity and access management (IAM) would need to modelled on the job roles in the business and these access roles would have tags allowed PII data that they are allowed to access. This would be centrally controlled and would be referenced across all the systems in the business.
> * The credentials for service account and/or system roles used to run automated processes like data pipelines should not be exposed to developers/engineers instead they should be stored in a remote secret store and only used for automated runs. For development, engineers will need to SSO into the system with the data so that all actions/data queries can be attributed to specific people and not shared service accounts.

Data access layers diagram: [`docs/images/data-access-layers.png`](docs/images/data-access-layers.png) (also in [`APPROACH.md`](APPROACH.md) Part 3).

Presidio SA recognisers (merged): [PR #2069](https://github.com/data-privacy-stack/presidio/pull/2069), [PR #2064](https://github.com/data-privacy-stack/presidio/pull/2064).
