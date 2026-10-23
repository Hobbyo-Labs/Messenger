using Shop.Fulfillment.Api;
using Shop.Fulfillment.Persistence;
using Shop.Platform;

var builder = WebApplication.CreateBuilder(args);
builder.AddShopService<FulfillmentDb>("fulfillment", typeof(Program).Assembly);

var app = builder.Build();
await app.EnsureDatabaseAsync<FulfillmentDb>();
await using (var scope = app.Services.CreateAsyncScope())
    await scope.ServiceProvider.GetRequiredService<FulfillmentDb>().SeedAsync();

app.MapFulfillmentEndpoints();
await app.RunAsync();
