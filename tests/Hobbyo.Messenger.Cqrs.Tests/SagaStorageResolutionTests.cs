using Hobbyo.Messenger.Cqrs.Sagas;

namespace Hobbyo.Messenger.Cqrs.Tests;

public class SagaStorageResolutionTests
{
    private sealed class PlainSaga : Saga;

    [EntitySagaStorage]
    private sealed class EntityAnnotatedSaga : Saga;

    [JsonSagaStorage("billing.invoice_saga_state")]
    private sealed class OwnJsonTableSaga : Saga;

    [EntitySagaStorage(MigrateFrom = SagaStorageKinds.Json)]
    private sealed class MigratingSaga : Saga;

    [Fact]
    public void Default_is_the_generic_json_table()
    {
        var (store, migrateFrom) = new SagaStoreOptions().Resolve(typeof(PlainSaga));

        Assert.Equal(SagaStoreDescriptor.Json(), store);
        Assert.Null(migrateFrom);
    }

    [Fact]
    public void Global_default_can_be_changed()
    {
        var options = new SagaStoreOptions().UseEntityStore();

        Assert.Equal(SagaStoreDescriptor.Entity(), options.Resolve(typeof(PlainSaga)).Store);
    }

    [Fact]
    public void Attribute_overrides_the_default_and_rules()
    {
        var options = new SagaStoreOptions().UseEntityStore().When(_ => true, s => s.EntityStore());

        Assert.Equal(SagaStoreDescriptor.Json("billing.invoice_saga_state"), options.Resolve(typeof(OwnJsonTableSaga)).Store);
        Assert.Equal(SagaStoreDescriptor.Entity(), new SagaStoreOptions().Resolve(typeof(EntityAnnotatedSaga)).Store);
    }

    [Fact]
    public void Attribute_can_declare_lazy_migration()
    {
        var (store, migrateFrom) = new SagaStoreOptions().Resolve(typeof(MigratingSaga));

        Assert.Equal(SagaStoreDescriptor.Entity(), store);
        Assert.Equal(SagaStoreDescriptor.Json(), migrateFrom);
    }

    [Fact]
    public void Rules_apply_in_order_before_the_default()
    {
        var options = new SagaStoreOptions()
            .When(t => t == typeof(PlainSaga), s => s.JsonStore("first"))
            .When(_ => true, s => s.JsonStore("second"));

        Assert.Equal(SagaStoreDescriptor.Json("first"), options.Resolve(typeof(PlainSaga)).Store);
    }

    [Fact]
    public void Explicit_configuration_wins_over_the_attribute()
    {
        var options = new SagaStoreOptions();
        options.For<OwnJsonTableSaga>().UseEntityStore().MigrateFrom(s => s.JsonStore("billing.invoice_saga_state"));

        var (store, migrateFrom) = options.Resolve(typeof(OwnJsonTableSaga));

        Assert.Equal(SagaStoreDescriptor.Entity(), store);
        Assert.Equal(SagaStoreDescriptor.Json("billing.invoice_saga_state"), migrateFrom);
    }
}
