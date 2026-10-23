using System.Reflection;
using Hobbyo.Messenger.Configuration;

namespace Hobbyo.Messenger.Handlers;

/// <summary>
/// Finds handler classes (the <see cref="HandlerAttribute"/> attribute or conventions from <see cref="HandlerDiscoveryOptions"/>)
/// and their methods named per <see cref="HandlerDiscoveryOptions.MethodNames"/>.
/// Public methods that look like a handler but do not match the convention are reported as errors (MSG001).
/// </summary>
public sealed class ConventionHandlerSource : IHandlerSource
{
    private const BindingFlags MethodFlags =
        BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

    public IEnumerable<HandlerDescriptor> Discover(HandlerDiscoveryContext context)
    {
        var discovery = context.Options.Discovery;

        foreach (var type in context.Types)
        {
            if (!TypeScanning.IsConcreteOrStatic(type) || !discovery.IsHandlerType(type))
                continue;

            foreach (var method in MessengerTrimming.Preserved(type).GetMethods(MethodFlags))
            {
                if (method.IsSpecialName || method.IsDefined(typeof(NotHandlerAttribute), false))
                    continue;

                if (discovery.MethodNames.Contains(method.Name))
                {
                    var parameters = method.GetParameters();
                    if (parameters.Length == 0)
                    {
                        context.Diagnostics.Error(DiagnosticCodes.MissingMessageParameter,
                            $"Handler method '{type.FullName}.{method.Name}' has no message parameter.");
                        continue;
                    }

                    yield return new HandlerDescriptor(parameters[0].ParameterType, type, method)
                    {
                        Source = nameof(ConventionHandlerSource),
                    };
                }
                else if (LooksLikeHandler(method, discovery))
                {
                    context.Diagnostics.Report(discovery.SuspiciousMethodSeverity, DiagnosticCodes.SuspiciousMethod,
                        $"Public method '{type.FullName}.{method.Name}' looks like a message handler but its name is not one of " +
                        $"[{string.Join(", ", discovery.MethodNames)}], so it will never be called. Rename it or mark it [NotHandler].");
                }
            }
        }
    }

    internal static bool LooksLikeHandler(MethodInfo method, HandlerDiscoveryOptions discovery)
    {
        if (discovery.SuspiciousMethodPrefixes.Any(p => method.Name.StartsWith(p, StringComparison.Ordinal)))
            return true;

        var first = method.GetParameters().FirstOrDefault();
        return first is not null && first.ParameterType.IsDefined(typeof(MessageIdentityAttribute), false);
    }
}
