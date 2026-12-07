# syntax=docker/dockerfile:1

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY .editorconfig global.json Directory.Build.props Directory.Packages.props ./
COPY src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj src/ServiceBroker.Net.Abstractions/
COPY src/ServiceBroker.Net.Client/ServiceBroker.Net.Client.csproj src/ServiceBroker.Net.Client/
COPY src/ServiceBroker.Net.TestBench/ServiceBroker.Net.TestBench.csproj src/ServiceBroker.Net.TestBench/

RUN dotnet restore src/ServiceBroker.Net.TestBench/ServiceBroker.Net.TestBench.csproj

COPY protos/ protos/
COPY src/ServiceBroker.Net.Abstractions/ src/ServiceBroker.Net.Abstractions/
COPY src/ServiceBroker.Net.Client/ src/ServiceBroker.Net.Client/
COPY src/ServiceBroker.Net.TestBench/ src/ServiceBroker.Net.TestBench/

RUN dotnet publish src/ServiceBroker.Net.TestBench/ServiceBroker.Net.TestBench.csproj \
    -c Release \
    -o /app/publish \
    --no-restore \
    -p:MinVerSkip=true

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app

ENV ASPNETCORE_URLS="http://+:5100"
EXPOSE 5100

COPY --from=build /app/publish ./

# Non-root execution (NFR-021)
USER $APP_UID

ENTRYPOINT ["dotnet", "ServiceBroker.Net.TestBench.dll"]
