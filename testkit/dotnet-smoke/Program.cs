using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;

var redis = GetArg("--redis") ?? "127.0.0.1:6379";
var prefix = GetArg("--prefix") ?? "smoke:";
var outPath = GetArg("--out");

var results = new Dictionary<string, object?>();
void Rec(string name, bool ok, string? detail = null)
    => results[name] = new Dictionary<string, object?> { ["ok"] = ok, ["detail"] = detail };

async Task Attempt(string name, Func<Task<(bool ok, string? detail)>> fn)
{
    try
    {
        var (ok, detail) = await fn();
        Rec(name, ok, detail);
    }
    catch (Exception ex)
    {
        Rec(name, false, ex.GetType().Name + ": " + Short(ex.Message));
    }
}

static string Short(string s) => s.Length <= 300 ? s : s[..300];

var services = new ServiceCollection();
services.AddStackExchangeRedisCache(o => { o.Configuration = redis; o.InstanceName = prefix; });
var sp = services.BuildServiceProvider();
var cache = sp.GetRequiredService<IDistributedCache>();

var mux = await ConnectionMultiplexer.ConnectAsync(redis);
var db = mux.GetDatabase();
async Task<long?> PttlMs(string key)
{
    try
    {
        var v = await db.ExecuteAsync("PTTL", prefix + key);
        return (long)v;
    }
    catch { return null; }
}

static byte[] V(string s) => System.Text.Encoding.UTF8.GetBytes(s);
var val = V("hello-value");

await Attempt("set-none/get", async () =>
{
    cache.Set("k-none", val);
    var got = cache.Get("k-none");
    return (got != null && got.SequenceEqual(val), null);
});
await Attempt("set-absolute/pttl", async () =>
{
    cache.Set("k-abs", val, new DistributedCacheEntryOptions().SetAbsoluteExpiration(TimeSpan.FromSeconds(60)));
    var pttl = await PttlMs("k-abs");
    return (pttl is >= 59000 and <= 61000, $"pttl_ms={pttl}");
});
await Attempt("set-sliding/refresh", async () =>
{
    cache.Set("k-slide", val, new DistributedCacheEntryOptions().SetSlidingExpiration(TimeSpan.FromSeconds(60)));
    cache.Refresh("k-slide");
    var pttl = await PttlMs("k-slide");
    return (pttl is >= 59000 and <= 61000, $"pttl_ms={pttl}");
});
await Attempt("remove/get-null", async () =>
{
    cache.Set("k-rm", val);
    cache.Remove("k-rm");
    return (cache.Get("k-rm") is null, null);
});
await Attempt("setasync/getasync", async () =>
{
    await cache.SetAsync("k-anone", val);
    var got = await cache.GetAsync("k-anone");
    return (got != null && got.SequenceEqual(val), null);
});
await Attempt("setasync-absolute/pttl", async () =>
{
    await cache.SetAsync("k-aabs", val, new DistributedCacheEntryOptions().SetAbsoluteExpiration(TimeSpan.FromSeconds(60)));
    var pttl = await PttlMs("k-aabs");
    return (pttl is >= 59000 and <= 61000, $"pttl_ms={pttl}");
});
await Attempt("setasync-sliding/refreshasync", async () =>
{
    await cache.SetAsync("k-aslide", val, new DistributedCacheEntryOptions().SetSlidingExpiration(TimeSpan.FromSeconds(60)));
    await cache.RefreshAsync("k-aslide");
    var pttl = await PttlMs("k-aslide");
    return (pttl is >= 59000 and <= 61000, $"pttl_ms={pttl}");
});
await Attempt("removeasync/get-null", async () =>
{
    await cache.SetAsync("k-arm", val);
    await cache.RemoveAsync("k-arm");
    return (await cache.GetAsync("k-arm") is null, null);
});
await Attempt("get-preexisting", async () =>
{
    // Raw write in the 8.x hash shape, then a pure-Get with no Lua involved.
    await db.HashSetAsync(prefix + "k-pre", new[] {
        new HashEntry("absexp", -1), new HashEntry("sldexp", -1),
        new HashEntry("data", "predata-bytes") });
    var g = cache.Get("k-pre");
    return (g != null && g.SequenceEqual(V("predata-bytes")), null);
});
await Attempt("refresh-remove-preexisting", async () =>
{
    await db.HashSetAsync(prefix + "k-pre2", new[] {
        new HashEntry("absexp", -1), new HashEntry("sldexp", -1),
        new HashEntry("data", "x") });
    cache.Refresh("k-pre2");
    cache.Remove("k-pre2");
    return (cache.Get("k-pre2") is null, null);
});
await Attempt("loop-1k", async () =>
{
    int fails = 0;
    string? firstErr = null;
    for (int i = 0; i < 1000; i++)
    {
        var k = $"k-loop-{i}";
        var v = V($"v-{i}");
        try
        {
            await cache.SetAsync(k, v);
            var g = await cache.GetAsync(k);
            if (g == null || !g.SequenceEqual(v)) { fails++; firstErr ??= $"mismatch {k}"; }
        }
        catch (Exception ex) { fails++; firstErr ??= ex.GetType().Name + ": " + Short(ex.Message); }
    }
    return (fails == 0, fails == 0 ? "1000/1000" : $"{1000 - fails}/1000 first={firstErr}");
});
await Attempt("aspnet-session", async () =>
{
    var builder = WebApplication.CreateBuilder();
    builder.WebHost.UseUrls("http://127.0.0.1:0");
    builder.Services.AddStackExchangeRedisCache(o => { o.Configuration = redis; o.InstanceName = prefix + "sess:"; });
    builder.Services.AddSession(o => { o.IdleTimeout = TimeSpan.FromMinutes(20); o.Cookie.HttpOnly = true; });
    var app = builder.Build();
    app.UseSession();
    app.MapGet("/sess-set", async (HttpContext ctx) =>
    {
        ctx.Session.SetString("roundtrip", "session-value-42");
        await ctx.Session.CommitAsync();
        return Results.Text("set-ok");
    });
    app.MapGet("/sess-get", (HttpContext ctx) =>
        Results.Text(ctx.Session.GetString("roundtrip") ?? "<missing>"));
    await app.StartAsync();
    try
    {
        var url = app.Urls.First().TrimEnd('/');
        var handler = new HttpClientHandler { CookieContainer = new CookieContainer() };
        using var http = new HttpClient(handler);
        var s1 = await http.GetStringAsync(url + "/sess-set");
        var s2 = await http.GetStringAsync(url + "/sess-get");
        return (s1 == "set-ok" && s2 == "session-value-42", $"set={s1} get={s2}");
    }
    finally { await app.StopAsync(); }
});

var json = JsonSerializer.Serialize(results, new JsonSerializerOptions { WriteIndented = true });
Console.WriteLine(json);
if (outPath != null) await File.WriteAllTextAsync(outPath, json);
bool allOk = results.Values.OfType<Dictionary<string, object?>>().All(d => d.TryGetValue("ok", out var o) && o is true);
return allOk ? 0 : 1;

string? GetArg(string name)
{
    for (int i = 0; i < args.Length - 1; i++) if (args[i] == name) return args[i + 1];
    return null;
}
