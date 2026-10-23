using System.Text.Json.Nodes;
using Hobbyo.Messenger.Cqrs;
using Hobbyo.Messenger.Cqrs.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Hobbyo.Messenger.EntityFrameworkCore.Tests;

/// <summary>v1 stored <c>Amount</c> as whole crowns, v2 stores <c>AmountInCents</c>. No handlers — only its stored state matters here.</summary>
[SagaVersion(2)]
public sealed class RefundSaga : Saga
{
    public Guid Id { get; set; }

    public long AmountInCents { get; set; }
}

public sealed class RefundSagaV1ToV2 : SagaStateUpcaster<RefundSaga>
{
    public override int FromVersion => 1;

    public override JsonNode Upcast(JsonNode state)
    {
        state["AmountInCents"] = state["Amount"]!.GetValue<long>() * 100;
        state.AsObject().Remove("Amount");
        return state;
    }
}

public class SagaStateUpcastingEfTests
{
    [Fact]
    public async Task Old_state_in_the_json_table_is_upcast_on_load_and_stored_in_the_new_shape()
    {
        await using var host = await EfTestHost.StartAsync();
        var id = Guid.NewGuid();
        var type = host.Services.GetRequiredService<SagaIdentities>().Of(typeof(RefundSaga));
        var state = $$"""{"Id":"{{id}}","Amount":12}""";
        var now = DateTimeOffset.UtcNow;
        await host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Database.ExecuteSqlAsync(
            $"INSERT INTO saga_state (SagaType, Id, State, Version, CreatedAt, UpdatedAt) VALUES ({type}, {id.ToString()}, {state}, {1L}, {now}, {now})"));

        await host.InScopeAsync<int>(async sp =>
        {
            var store = sp.GetRequiredService<SagaStoreProvider>().Create(sp, SagaStoreDescriptor.Json());
            var loaded = (await store.LoadAsync(typeof(RefundSaga), id.ToString(), default))!;
            var saga = (RefundSaga)loaded.Saga;
            Assert.Equal(1200, saga.AmountInCents);

            saga.AmountInCents += 50;
            await store.UpdateAsync(saga, id.ToString(), loaded.Version, default);
            return await sp.GetRequiredService<TestDb>().SaveChangesAsync();
        });

        var stored = await host.InScopeAsync(sp => sp.GetRequiredService<TestDb>().Database
            .SqlQuery<string>($"SELECT State AS Value FROM saga_state WHERE Id = {id.ToString()}").SingleAsync());
        Assert.StartsWith("""{"$version":2,""", stored);
        Assert.Contains("\"AmountInCents\":1250", stored);
    }
}
