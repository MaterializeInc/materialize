# Design Document Guidance: LLMs

Well we made it. A document about writing documents. This document offers some guidelines on writing design documents with LLMs. LLMs make generating text easy. Lots of text. Sometimes amazing text. Text that could be a design document. But people, not LLMs, should write design documents.

## Is a design doc necessary?

Design documents are not always required. A design document establishes and communicates a direction when there is ambiguity. The document is there to identify an issue, propose a set of solutions and their tradeoffs, and identify a path forward. We write a design doc when any of these apply:

- The problem spans multiple teams. The design document helps to communicate how each area is affected.
- The proposed solutions are not trivially undone. These solutions have dependents, whether that is user visible behavior, or other components.
- The tradeoffs encumber the architecture. Tradeoffs that limit or dictate future decisions deserve scrutiny.

See also the [design process README](README.md).

## Why not just have the LLM write it?

The information and context to identify and judge a design require more than just looking at code. The LLM doesn't know about customer commitments, org priorities, what was tried two years ago and why it failed, which team is understaffed, or what the roadmap looks like. People have a level of understanding that can dictate what the right path forward looks like.

Beyond the context, writing is thinking. Much of the design doc’s value comes from the author working through the problem, considering alternatives and impact, and building out a mental model. If the LLM writes the prose, the author may never build that knowledge or confront the hard parts.

LLMs work bottom-up (down-top sounds weird, right?), starting by building context from the current implementation and working towards an abstract, high level concept. The LLM ends up biased, as it will base solutions on what is there. That approach is reasonable for a number of reasons, but it does exclude some options (e.g. should we rethink a larger portion of this architecture, is it worth putting into the product given the effort and tradeoffs, etc.). People work top-down, starting at goals and abstract concepts, and working down into the details.

To make this successful, each party should contribute based on individual strengths. What we would like to see is people communicating the design and weighing the tradeoffs, while LLMs perform the time/text intensive research and cross-checking.

**Ultimately, the person, not the LLM, is responsible for the content and should be able to defend it.** A litmus test might include:

- Can I defend each statement in review without an LLM?
- Does each statement say what I mean?

## What contributions people are expected to make

The prose of the document is expected to be written by people. This is where an engineer communicates the problem, potential solutions, and reasoning about the best course of action going forward. Examples include:

- Problem statement
- Goals / Non-goals
- Architecture / Data Model
    - People decide on the architecture and data models, LLMs generate collateral
- Tradeoffs
- Definition of success

If using an LLM, the other important role a person must fulfill is verifying the information an LLM provides. LLMs make confident claims about everything, regardless of evidence. While this might get you elected, it’s not of much use in a design doc. A person must ensure the information is correct (ask the AI to provide links, review them, etc.).

## What contributions can come from LLMs

LLMs should be used in support of developing that document. Here are some examples of places where LLMs would be appropriate.

- Research
    - LLMs are good at searching through lots of code, and answering questions about what they find.
    - LLMs can identify similar problems and solutions beyond the code base
- Resources and references
    - Generating diagrams, graphics, code snippets, etc.
    - References to code (e.g. links to specific sections)
- Adversarial gap analysis
    - Ask the omission question: “Assume this design fails in production six months after launch. Based only on what is omitted or under-specified in this document, what caused the outage?”
    - Restrict the focus to specific areas: upgrade/migration, security, cascading failures
- Generating alternatives
    - Ask for approaches that don’t build on what’s in the document already
    - Ask for comparisons against the the selected approach
- Grammar, review, tightening/rewording

## Appendix

LLMs like to create design docs that are used as a guide to make a series of changes.  These temporary design docs act as a guide for LLMs. They are generally added as the first PR in a stack, and then removed by the final PR.  These are not meant for human consumption.

Our guidance for LLMs should put these temporary design documents in a separate folder that doesn’t trigger slack notifications in `#rnd-design-docs` (e.g. `/llm/plan`).
