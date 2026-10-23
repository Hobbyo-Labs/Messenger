; Unshipped analyzer release
; https://github.com/dotnet/roslyn-analyzers/blob/main/src/Microsoft.CodeAnalysis.Analyzers/ReleaseTrackingAnalyzers.Help.md

### New Rules

Rule ID | Category | Severity | Notes
--------|----------|----------|-------
MSG001 | Hobbyo.Messenger | Warning | MessengerAnalyzer — public method on a [Handler] class looks like a handler but its name is not a handler method name
MSG003 | Hobbyo.Messenger | Warning | MessengerAnalyzer — handler method without a message parameter
MSG010 | Hobbyo.Messenger | Warning | MessengerAnalyzer — [MessageIdentity] with an empty name
