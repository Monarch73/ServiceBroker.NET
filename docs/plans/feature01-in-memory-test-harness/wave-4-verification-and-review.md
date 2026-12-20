# Wave 4 — Full Deterministic Gate, Package Verification & Parallel Dual Review

## Goal

Validate the complete `ServiceBroker.Net.Testing` implementation with deterministic `.NET 10` checks, NuGet package inspection, LF line-ending verification, and parallel independent read-only reviews.

---

## Sequential Verification Gate

1. `dotnet --version` — confirm active SDK starts with `10.` (per `global.json`).
2. `dotnet restore` — confirm zero `NU1903` warnings/errors.
3. `dotnet format --verify-no-changes --no-restore` — exit code `0`.
4. `dotnet build --no-restore` — `0 Warning(s), 0 Error(s)`.
5. Pack check (then delete `obj/pack-check`):
   - `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --no-build -o obj/pack-check`
   - `dotnet pack src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj --no-build -o obj/pack-check`
   - `dotnet pack src/ServiceBroker.Net.Testing/ServiceBroker.Net.Testing.csproj --no-build -o obj/pack-check`
   - Inspect `ServiceBroker.Net.Testing.*.nupkg`: verify `.nuspec` has **zero** references to `Microsoft.Data.SqlClient`, `ServiceBroker.Net.Service`, `ServiceBroker.Net.TestBench`, `MinVer`, or `Roslynator`, and confirm `README.md` + `ServiceBroker.Net.Testing.xml` are present inside the archive.
6. Line-ending & hygiene check on all created/modified files: `HasCrlf=False`, `EndsWithLf=True`, zero leftover `obj/pack-check`, zero edits to `AGENTS.md` / `GEMINI.md` / `.agents/`.
7. Tests:
   - `dotnet test --no-build --filter TestCategory=Unit --verbosity normal` (mandatory).
   - Confirm full suite status if Docker is online.

---

## Parallel Read-Only Dual Review

Launch **in parallel** (`EnableWriteTools: false`):
- **`dotnet-reviewer`** — correctness, concurrency/race safety, `TimeProvider` safety, binary/package compatibility, XML docs, test quality, and adherence to `csharp14-dotnet10-standards.md`.
- **`dotnet-clean-reviewer`** — Clean Code & Clean Architecture (SOLID, separation of `Transport`/`Observation`/`Runtime`, `RCS1060`, `IDE0130`/`IDE0161`, encapsulation, zero duplication, zero dead code).

## Fix Loop (Max 3 Rounds)

If either reviewer returns `CHANGES_REQUESTED`, consolidate all `Blocker` and `Major` findings, fix sequentially via `dotnet-implementer` (`Workspace: "inherit"`), re-run the deterministic gate, and re-verify via `send_message` until both return **`PASS`** (`0` Blocker, `0` Major).
