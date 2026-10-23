using System.Reflection;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Cqrs.UseCases;

/// <summary>
/// Discovers use cases — concrete subclasses of <see cref="UseCase{TInput}"/> / <see cref="UseCase{TInput,TResult}"/> in the scanned assemblies
/// (no <see cref="HandlerAttribute"/> needed):
/// <list type="bullet">
/// <item><c>ExecuteAsync</c> → handler of the input (<see cref="CqrsHandlerKinds.UseCase"/>),</item>
/// <item>public instance methods <c>On(TEvent, ...)</c> → inline-only listeners (<see cref="CqrsHandlerKinds.UseCaseListener"/>).</item>
/// </list>
/// Respects <see cref="Configuration.HandlerDiscoveryOptions.ExcludeTypes"/> and <see cref="NotHandlerAttribute"/> (an explicit <c>AddHandler</c> wins).
/// Public methods that look like a listener but don't follow the convention (<c>OnEventCreated</c>, <c>Handle</c>) are reported as CQRS007.
/// </summary>
public sealed class UseCaseHandlerSource : IHandlerSource
{
    public const string ListenerMethodName = "On";

    private static readonly string[] SuspiciousPrefixes = ["On", "Handle", "Consume"];

    public IEnumerable<HandlerDescriptor> Discover(HandlerDiscoveryContext context)
    {
        foreach (var type in context.Types)
        {
            if (!type.IsClass || type.IsAbstract || !context.Options.Discovery.IsIncluded(type))
                continue;

            var useCaseBase = FindUseCaseBase(type);
            if (useCaseBase is null)
                continue;

            if (type.ContainsGenericParameters)
            {
                context.Diagnostics.Error(CqrsDiagnosticCodes.InvalidUseCase,
                    $"Use case '{type.FullName}' is an open generic type; close it or make it abstract.");
                continue;
            }

            var inputType = useCaseBase.GetGenericArguments()[0];
            var methods = MessengerTrimming.Preserved(type).GetMethods(BindingFlags.Public | BindingFlags.Instance);
            var execute = methods
                .Single(m => m.Name == nameof(UseCase<object>.ExecuteAsync) && m.GetBaseDefinition().DeclaringType == useCaseBase);

            yield return new HandlerDescriptor(inputType, type, execute)
            {
                Kind = CqrsHandlerKinds.UseCase,
                Source = nameof(UseCaseHandlerSource),
            };

            foreach (var method in methods)
            {
                if (method.IsSpecialName || method.DeclaringType == typeof(object) || method.DeclaringType == useCaseBase ||
                    method.Name == execute.Name || method.IsDefined(typeof(NotHandlerAttribute), false))
                    continue;

                if (method.Name == ListenerMethodName)
                {
                    if (method.GetParameters().Length == 0)
                    {
                        context.Diagnostics.Error(DiagnosticCodes.MissingMessageParameter,
                            $"Use case listener '{type.FullName}.{method.Name}' has no event parameter.");
                        continue;
                    }

                    yield return new HandlerDescriptor(method.GetParameters()[0].ParameterType, type, method)
                    {
                        Kind = CqrsHandlerKinds.UseCaseListener,
                        IsInlineOnly = true,
                        Source = nameof(UseCaseHandlerSource),
                    };
                }
                else if (SuspiciousPrefixes.Any(p => method.Name.StartsWith(p, StringComparison.Ordinal)))
                {
                    context.Diagnostics.Error(CqrsDiagnosticCodes.SuspiciousUseCaseMethod,
                        $"Public method '{type.FullName}.{method.Name}' on use case looks like an event listener but only methods named " +
                        $"'{ListenerMethodName}' are called. Rename it or mark it [NotHandler].");
                }
            }
        }
    }

    /// <summary>The closed <c>UseCase&lt;TInput&gt;</c> / <c>UseCase&lt;TInput, TResult&gt;</c> in the base type hierarchy, otherwise null.</summary>
    public static Type? FindUseCaseBase(Type type)
    {
        for (var current = type.BaseType; current is not null; current = current.BaseType)
        {
            if (!current.IsGenericType) continue;

            var definition = current.GetGenericTypeDefinition();
            if (definition == typeof(UseCase<>) || definition == typeof(UseCase<,>))
                return current;
        }

        return null;
    }
}
