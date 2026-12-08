# Architecture & SOLID Principles (Go)

When writing, refactoring, or reviewing Go code in this repository, adhere to these idiomatic Go adaptations of the SOLID principles. **Do not apply traditional class-based OOP patterns.**

## 1. Single Responsibility Principle (SRP)
* **Package Cohesion:** Keep packages small and domain-focused. Never create catch-all packages like `utils`, `helpers`, `common`, or `models`.
* **Focused Types & Functions:** A `struct` should manage one cohesive state or external dependency. Functions should do one thing, stay short, and avoid side effects unrelated to their name.
* **Separation of Concerns:** Keep transport layers (HTTP/gRPC handlers), business logic (services), and persistence (repositories) decoupled.

## 2. Open/Closed Principle (OCP)
* **Composition Over Inheritance:** Extend behavior using **struct embedding**, **decorator wrappers**, or **functional options** (`WithTimeout(...)`) rather than modifying existing, stable core logic.
* **Strategy via Interfaces:** When new behaviors or drivers are needed (e.g., adding a new payment provider or storage backend), define an interface at the extension point and add a new implementation instead of adding `switch`/`if-else` branches to existing functions.

## 3. Liskov Substitution Principle (LSP)
* **Honor Implicit Contracts:** Any type implementing an interface must strictly adhere to its expected behavior, error semantics, and concurrency safety—not just its method signatures.
* **No Surprise Panics or No-Ops:** Implementations (including test mocks/stubs) must not panic on valid inputs or silently ignore operations unless explicitly documented by the interface contract (e.g., `io.Discard`).
* **Standard Library Alignment:** Prefer implementing standard library interfaces (`io.Reader`, `io.Writer`, `fmt.Stringer`, `error`) when types naturally fit those behaviors.

## 4. Interface Segregation Principle (ISP)
* **Keep Interfaces Tiny:** Limit interfaces to **1–3 methods**. If an interface grows beyond 3 methods, split it into smaller, composable interfaces (e.g., `Reader` and `Writer` composed into `ReadWriter`).
* **Consumer-Defined Interfaces:** Define interfaces in the **package that consumes them**, not the package that implements them. Only include the exact methods the consumer actually calls.

## 5. Dependency Inversion Principle (DIP)
* **Accept Interfaces, Return Structs:** Constructors and functions should accept interface parameters for their dependencies and return concrete `*Struct` pointers.
* **Explicit Constructor Injection:** Pass dependencies explicitly via `New...` constructor functions (e.g., `func NewOrderService(repo OrderRepository, log Logger) *OrderService`). Never rely on global mutable state or `init()` functions to wire dependencies.
* **No Premature Interfaces:** Do not create an interface for a struct that only has one concrete implementation unless it crosses an I/O boundary (database, network, filesystem, clock) that requires mocking in unit tests.


# Documentation & Writing Style (ASD-STE100)

When you write or edit README files, Markdown documentation, Go doc comments, or user-facing error messages, follow the **ASD-STE100 (Simplified Technical English)** rules below. 

## 1. Sentence Structure
* **Keep Sentences Short:** Write procedural instructions with a maximum of **20 words** per sentence. Write descriptive text with a maximum of **25 words** per sentence.
* **One Idea per Sentence:** Do not combine multiple actions or unrelated facts into one long sentence.
* **Use Active Voice:** Write in the active voice. Avoid passive voice (e.g., write *"The server validates the token,"* not *"The token is validated by the server"*).
* **Use Imperative Mood for Instructions:** Start steps and instructions with an action verb (e.g., *"Run the command,"* *"Set the environment variable"*).

## 2. Word Choice & Verbs
* **One Word, One Meaning:** Use simple, standard English words consistently. Do not use synonyms for variety (e.g., always use *"start"*, never alternate between *"initiate"*, *"commence"*, and *"launch"*).
* **Use Simple Verbs:** Replace complex verbs with simple, single-word verbs:
  * Use **use** (not *utilize*).
  * Use **get** (not *obtain* or *acquire*).
  * Use **send** (not *transmit*).
  * Use **stop** (not *terminate*).
  * Use **check** (not *verify*).
  * Use **make** or **create** (not *generate* or *instantiate*).
* **Avoid Phrasal Verbs:** Use single-word verbs instead of multi-word verbs (e.g., use *"remove"* instead of *"take out"*; use *"find"* instead of *"look up"*).
* **Avoid Gerunds & "-ing" Forms:** Do not use "-ing" words as nouns or modifiers when a simpler phrasing works (e.g., write *"To start the service, run..."* instead of *"For starting the service, run..."*).

## 3. Nouns & Modifiers
* **Limit Noun Clusters:** Do not stack more than **three nouns** together. Use prepositions to break up long technical phrases (e.g., write *"the timeout for the HTTP client connection"* instead of *"the HTTP client connection timeout configuration"*).
* **Define Acronyms:** Write the full term on first use, followed by the acronym in parentheses, unless it is universally known in Go (such as `HTTP`, `JSON`, `URL`, `SQL`, `API`).

## 4. Formatting & Clarity
* **Use Vertical Lists:** Use bulleted or numbered lists when you present three or more items or sequential steps.
* **State Conditions First:** Put the condition at the start of the sentence (e.g., *"If the file does not exist, the function returns an error."*).
* **No Jargon or Filler:** Remove conversational filler, idioms, metaphors, and Latin abbreviations (write *"for example"* instead of *"e.g."*; write *"that is"* instead of *"i.e."*).

## Quick Examples

| Non-Compliant (Avoid) | ASD-STE100 Compliant (Use) |
| :--- | :--- |
| *Utilize the `NewClient` constructor in order to instantiate a connection to the database.* | *Use the `NewClient` function to connect to the database.* |
| *An error will be returned by the handler if authentication fails during request processing.* | *If authentication fails, the handler returns an error.* |
| *Ensure that all environment configuration parameter values are properly initialized prior to starting the server.* | *Set all environment variables before you start the server.* |


# Git Workflow & Commit Standards

Follow these rules when you create branches, stage changes, and write commit messages.

## 1. Feature Branch Workflow
* **Never Commit Directly to Main:** Do not commit directly to `main` or `master`. Always create a new branch from the latest `main` branch before you edit files.
* **Branch Naming Format:** Use `<type>/<short-kebab-case-description>` for all branch names.
  * `feat/` for new features (e.g., `feat/add-jwt-middleware`)
  * `fix/` for bug fixes (e.g., `fix/handle-nil-pointer-in-parser`)
  * `refactor/` for code restructuring without behavior changes (e.g., `refactor/split-user-repository`)
  * `docs/` for documentation updates (e.g., `docs/update-api-readme`)
  * `test/` for adding or updating tests (e.g., `test/add-order-service-mocks`)
  * `chore/` for tooling, dependencies, or CI updates (e.g., `chore/upgrade-go-1-24`)
* **Keep Branches Focused:** Limit each branch to one single task, issue, or feature. Do not mix unrelated refactoring with feature changes.
* **SHA-256 Repository CI:** This repository uses Git's `sha256` object format. Use `actions/checkout@v6` (`>= v6.0.3`) or newer in GitHub Actions workflows so repository initialization supports SHA-256.

## 2. Conventional Commits
Format all commit messages according to the **Conventional Commits 1.0.0** specification:

```text
<type>[optional scope]: <description>

[optional body]

[optional footer(s)]
```

### Allowed Types
* `feat`: Adds a new feature to the codebase.
* `fix`: Fixes a bug in the codebase.
* `refactor`: Changes code structure without fixing a bug or adding a feature.
* `docs`: Updates documentation or comments only.
* `test`: Adds missing tests or corrects existing tests.
* `perf`: Improves performance.
* `build`: Changes build scripts, Go modules (`go.mod`/`go.sum`), or external dependencies.
* `ci`: Changes CI/CD configuration files and scripts.
* `chore`: Updates routine tasks or tooling that do not modify `src` or test files.

### Commit Message Rules
* **Scope (Optional):** Use a lowercase package or domain name in parentheses to show the affected area (e.g., `feat(auth):`, `fix(store):`, `docs(api):`).
* **Imperative Mood:** Write the `<description>` in the imperative, present tense (e.g., *"add timeout option"*, not *"added timeout option"* or *"adds timeout option"*).
* **Formatting:** Start the `<description>` with a lowercase letter. Do not end the subject line with a period. Keep the subject line under **72 characters**.
* **Breaking Changes:** Append `!` after the type/scope (e.g., `feat(api)!: remove v1 user endpoint`) and add a `BREAKING CHANGE:` footer explaining what changed and how to migrate.
* **Atomic Commits:** Make small, self-contained commits that compile and pass all tests (`go test ./...`) on their own.

### Examples
* `feat(payment): add stripe webhook signature check`
* `fix(db): close rows after query error`
* `refactor(user): extract repository interface to consumer package`
* `docs(readme): add local setup steps`

