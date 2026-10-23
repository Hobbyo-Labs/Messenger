using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Shop.Infrastructure.Messaging;
using Shop.Infrastructure.Persistence;

namespace Shop.Infrastructure;

/// <summary>Builds the application host. Two hosts over the same database simulate two deployments in the storage-migration scenario.</summary>
public static class ShopHost
{
    public static IHost Build(string connectionString, Action<SagaStoreOptions>? sagaStorage = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders(); // the output comes from middleware and handlers via Narrator
        builder.Services
            .AddShopPersistence(connectionString)
            .AddShopMessaging(sagaStorage);
        return builder.Build();
    }
}
