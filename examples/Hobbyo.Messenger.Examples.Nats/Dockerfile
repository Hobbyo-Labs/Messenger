# One image with all three apps; compose picks the entry point. Build context = repository root.
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY . .
RUN for p in Ordering.Service Fulfillment.Service Shop.Driver; do \
      dotnet publish "examples/Hobbyo.Messenger.Examples.Nats/$p/$p.csproj" -c Release -o "/app/$p" || exit 1; \
    done

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
