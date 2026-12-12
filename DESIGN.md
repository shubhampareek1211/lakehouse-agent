# User story

Analytics personnel often need to develop new dashboards to monitor new key performance indicators (KPIs). Non-technical people then often wish to access and analyse this data – seeing how KPIs evolve (almost) in real-time.

When defining new KPIs, Data Engineers must analyse data sources and define SQL code to construct new tables in a Databricks data warehouse (based upon the widely adopted ‘Medallion Architecture’). This can prove labour intensive.

Analysts then use SQL to interrogate data and produce reports to respond to requests (from non-technical people) regarding data. Occasionally, another Data Engineer will need to analyse and repair data pipelines.

My aim is to develop an agentic solution to support automated creation of tables, and analysis of data (using Natural Language) and repair of data pipelines.

## Background

Last summer I worked as a Data Engineer for a micro-drama company (VeYou) – designing their data warehouse (also following the Medallion Architecture).

I wanted to extend this functionality by creating an agent to automatically produce SQL code to create new tables (from the Silver layer) which could then be used to underpin both internal and external dashboards.

Furthermore, I wanted to provide non-technical people with access to analyse the data (via a Natural Language to SQL agent). 



# Design

## Technical design

The Orchestrator controls both the context and progress of system processing. It also manages a stream of tasks sent from a FastAPI-based back end (operating on Google Cloud Run).

Execution instructions are sent from the back-end to the Google ADK. Within this environment, the Orchestrator manages:

Specification Reader – analyses user requests to produce structured definitions.

Builder Agent – generates SQL code and pipeline code using the defined specifications.

Code validation – confirms that generated code conforms to set rules. It also checks that SQL queries adhere to defined rules and checks counts of rows in tables.

Critic Agent – analyses generated SQL code and tables to confirm that they conform to the defined specifications. Should they not, the Critic provides information back to the Generator to enable re-processing to occur.

Human authorisation – people can then check generated SQL code (and re-edit if desired) before providing authorisation for changes to be implemented.

Promoter Agent – implements authorised changes and builds new tables (in Gold).

## Explorer Agent

The Explorer Agent analyses data using Natural Language and can query Gold layer tables (part of the Medallion Architecture).

A separate Verifier Agent re-executes SQL evidence to check that generated answers can indeed be re-created. It also confirms that the values provided in answers are correct.

Should answers not pass these checks then they are specifically labelled as not having been verified – rather than being presented as verified answers.

## Ops Investigator

The Ops Investigator analyses both data and data pipelines to determine why problems may have occurred.

It then analyses to establish the cause of any issues and can automatically formulate solutions to resolve them – to fix development pipeline problems for instance.

# Evaluation

For each data-set, I prepared manually defined ‘golden’ YAML files (stored in the ‘evals/tasks’ folder in our repository).

Within this information I defined:

8 test cases (for building new tables) – each with manually defined SQL code.

3 Explorer test questions.

5 types of artificial faults that can be introduced into data pipelines.

2 test cases for injecting prompts.

8 test cases relating to specifications.

Up to three re-processing cycles can be undertaken for each task.

For building tasks, generated tables are compared with golden tables. For Explorer tasks, the system automatically re-executes evidence SQL to independently check generated answers.

# Metrics

Both ‘pass@1’ and ‘pass^3’ metrics are used to assess the proportion of first-time and multi-time successful completions, respectively.

# Token cost

I produced a method to estimate costs (in terms of number of tokens) at various points in our process:

Cost = (Number of input tokens × cost per input token) + (Number of output tokens × cost per output token)

The overall cost for a given task is obtained by summing together costs for all models used for that task.

I assumed the following model costs:

Gemini 3.5 Flash (for Generator) – $1.50 per million input token cost; $9.00 per million output token cost.

Gemini 3.1 Pro (for Critic) – $2.00 per million input token cost; $12.00 per million output token cost.

For example, for a build task requiring around 40,000 input tokens and 6,000 output tokens, the cost would be:

0.04 × $1.50 + 0.006 × $9.00 = $0.114

So, average build task costs around $0.12.

My estimated costs were:

Build task – ~$0.12

Explorer question – ~$0.13

Ops investigation – ~$0.28

If rather than re-starting a process from scratch, previously made tool calls can be re-used – thereby reducing the combined cost of building and querying by around 58%.

# Risks & caveats

## Open source & cost

As an open-access solution, our system is available for anyone to use – meaning that anybody can request that new tables be created, and/or ask for authorisation for changes to be implemented. Our current system does not offer robust enough controls to effectively manage access.

Further, because our system can invoke Databricks processing, open access could lead to unforeseen increases in cloud computing costs.

Previously I faced this exact problem (running out of cloud credits on Azure) – and so transferred my work to AWS to take advantage of its 14 day free period.

## AI altering production data

Generally it is not desirable to allow AI to automatically alter production data pipelines – without further controls in place.

To overcome this, I introduced a process whereby people must manually authorise changes (before the system can implement them and build new Gold tables).

## Generator-Critic

Whilst the Critic regularly detected errors in generated outputs, an ablation analysis did not show any improvement in pass rates.

Nevertheless, I chose to continue using the Critic as a further check (prior to human authorisation) to add extra assurance.
