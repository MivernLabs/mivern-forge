---
license: apache-2.0
language: [en]
pipeline_tag: text-generation
library_name: transformers
---

# Math answer training example

This model is a causal language model fine-tuned to give short numeric answers to
grade-school math questions. The evaluation measures loss on the answer tokens
of up to 16 questions from the GSM8K test split.
