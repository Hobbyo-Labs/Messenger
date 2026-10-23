using System.Reflection;
using Hobbyo.Messenger.Cqrs.Entities;
using Hobbyo.Messenger.Handlers;

namespace Hobbyo.Messenger.Cqrs.Handlers;

/// <summary>
/// <c>Handle</c>/<c>HandleAsync</c> methods on aggregates (see <see cref="CqrsOptions.Aggregates"/>):
/// <list type="bullet">
/// <item>instance → <see cref="CqrsHandlerKinds.Aggregate"/>: the aggregate is loaded by the id in the message, then <see cref="IEntityStore{TEntity}.UpdateAsync"/> on success,</item>
/// <item>static → <see cref="CqrsHandlerKinds.AggregateFactory"/>: the returned aggregate is stored via <see cref="IEntityStore{TEntity}.AddAsync"/>.</item>
/// </list>
/// </summary>
public sealed class AggregateHandlerSource(CqrsOptions options) : IHandlerSource
{
    private const BindingFlags MethodFlags = BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

    public IEnumerable<HandlerDescriptor> Discover(HandlerDiscoveryContext context)
    {
        var methodNames = context.Options.Discovery.MethodNames;

        foreach (var type in context.Types.Where(options.IsAggregate))
        {
            foreach (var method in MessengerTrimming.Preserved(type).GetMethods(MethodFlags))
            {
                if (method.IsSpecialName || method.IsDefined(typeof(NotHandlerAttribute), false))
                    continue;

                if (!methodNames.Contains(method.Name))
                {
                    if (options.SuspiciousAggregateMethodPrefixes.Any(p => method.Name.StartsWith(p, StringComparison.Ordinal)))
                        context.Diagnostics.Report(options.SuspiciousAggregateMethodSeverity, CqrsDiagnosticCodes.SuspiciousAggregateMethod,
                            $"Public method '{type.FullName}.{method.Name}' on aggregate looks like a message handler but its name is not one of " +
                            $"[{string.Join(", ", methodNames)}], so it will never be called by the messenger. Rename it or mark it [NotHandler].");
                    continue;
                }

                var parameters = method.GetParameters();
                if (parameters.Length == 0)
                {
                    context.Diagnostics.Error(DiagnosticCodes.MissingMessageParameter,
                        $"Aggregate handler method '{type.FullName}.{method.Name}' has no message parameter.");
                    continue;
                }

                var descriptor = new HandlerDescriptor(parameters[0].ParameterType, type, method)
                {
                    Kind = method.IsStatic ? CqrsHandlerKinds.AggregateFactory : CqrsHandlerKinds.Aggregate,
                    Source = nameof(AggregateHandlerSource),
                };
                descriptor.Properties[CqrsHandlerProperties.AggregateType] = type;
                yield return descriptor;
            }
        }
    }
}
