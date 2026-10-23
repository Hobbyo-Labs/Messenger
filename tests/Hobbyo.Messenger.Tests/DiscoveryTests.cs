using Hobbyo.Messenger.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.Tests;

public class DiscoveryTests
{
    [Fact]
    public void Including_another_assembly_keeps_scanning_the_calling_assembly()
    {
        // e.g. a module or a contracts package: the host's own handlers must still be found
        var builder = new ServiceCollection().AddMessenger(o => o.Discovery.IncludeAssemblyOf<Envelope>());

        Assert.Contains(typeof(DiscoveryTests).Assembly, builder.Options.Discovery.ScannedAssemblies);
        Assert.Contains(typeof(Envelope).Assembly, builder.Options.Discovery.ScannedAssemblies);
    }

    [Fact]
    public void Scanning_the_calling_assembly_can_be_turned_off()
    {
        var builder = new ServiceCollection().AddMessenger(o =>
        {
            o.Discovery.ScanCallingAssembly = false;
            o.Discovery.IncludeAssemblyOf<Envelope>();
        });

        Assert.Equal([typeof(Envelope).Assembly], builder.Options.Discovery.ScannedAssemblies);
    }

    [Fact]
    public void Without_explicit_assemblies_the_calling_assembly_is_scanned()
    {
        var builder = new ServiceCollection().AddMessenger();

        Assert.Equal([typeof(DiscoveryTests).Assembly], builder.Options.Discovery.ScannedAssemblies);
        Assert.IsType<MessengerOptions>(builder.Options);
    }
}
