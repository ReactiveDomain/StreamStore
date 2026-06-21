# Build the minimal StreamStore gRPC host. Build context is the repo root.
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY . .
RUN dotnet publish host/StreamStore.Host/StreamStore.Host.csproj -c Release -o /out /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /out .
RUN mkdir -p /data
ENV PORT=8080 \
    DATA_DIR=/data \
    ASPNETCORE_ENVIRONMENT=Production
EXPOSE 8080
VOLUME /data
ENTRYPOINT ["dotnet", "StreamStore.Host.dll"]
