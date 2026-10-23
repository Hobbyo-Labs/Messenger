using Shop.Ordering.Api;
using Shop.Ordering.Persistence;
using Shop.Platform;

var builder = WebApplication.CreateBuilder(args);
builder.AddShopService<OrderingDb>("ordering", typeof(Program).Assembly);

var app = builder.Build();
await app.EnsureDatabaseAsync<OrderingDb>();
app.MapOrderEndpoints();
await app.RunAsync();
