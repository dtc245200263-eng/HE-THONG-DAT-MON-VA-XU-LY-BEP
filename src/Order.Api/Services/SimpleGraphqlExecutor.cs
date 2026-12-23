using System.Text.RegularExpressions;
using Order.Api.Contracts;

namespace Order.Api.Services;

public sealed class SimpleGraphqlExecutor
{
    private static readonly string[] SupportedOrderFields =
    [
        "id",
        "customerName",
        "menuItemId",
        "menuItemName",
        "quantity",
        "totalPrice",
        "orderedAt",
        "updatedAt",
        "status",
        "priority"
    ];

    private static readonly string[] SupportedMenuFields =
    [
        "id",
        "name",
        "price",
        "isAvailable"
    ];

    private readonly InMemoryOrderStore _store;

    public SimpleGraphqlExecutor(InMemoryOrderStore store)
    {
        _store = store;
    }

    public GraphqlResponse Execute(string? query)
    {
        if (string.IsNullOrWhiteSpace(query))
        {
            return GraphqlResponse.FromError("Truy van GraphQL khong duoc rong.");
        }

        var normalized = Regex.Replace(query, @"\s+", " ");
        if (!Regex.IsMatch(normalized, @"\b(query|mutation)?\b\s*\{", RegexOptions.IgnoreCase))
        {
            return GraphqlResponse.FromError(
                "Truy van can co dang: query { orders { id status } }.");
        }

        var data = new Dictionary<string, object?>();

        var orderMatch = Regex.Match(
            normalized,
            @"\borders\s*\{\s*(?<fields>[A-Za-z]+(?:\s+[A-Za-z]+)*)\s*\}",
            RegexOptions.IgnoreCase);
        if (orderMatch.Success)
        {
            var fields = ParseFields(orderMatch.Groups["fields"].Value);
            var error = ValidateFields(fields, SupportedOrderFields);
            if (error is not null)
                return GraphqlResponse.FromError(error);

            var result = _store.GetOrders(null)
                .Select(order => ShapeOrder(order, fields))
                .ToArray();
            data["orders"] = result;
        }

        var menuMatch = Regex.Match(
            normalized,
            @"\bmenu\s*\{\s*(?<fields>[A-Za-z]+(?:\s+[A-Za-z]+)*)\s*\}",
            RegexOptions.IgnoreCase);
        if (menuMatch.Success)
        {
            var fields = ParseFields(menuMatch.Groups["fields"].Value);
            var error = ValidateFields(fields, SupportedMenuFields);
            if (error is not null)
                return GraphqlResponse.FromError(error);

            var result = _store.GetMenu()
                .Select(item => ShapeMenuItem(item, fields))
                .ToArray();
            data["menu"] = result;
        }

        if (data.Count == 0)
        {
            return GraphqlResponse.FromError(
                "Truy van can yeu cau root field orders hoac menu.");
        }

        return GraphqlResponse.FromData(data);
    }

    private static IReadOnlyList<string> ParseFields(string value) =>
        value
            .Split(' ', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();

    private static string? ValidateFields(
        IReadOnlyList<string> fields,
        IReadOnlyList<string> supportedFields)
    {
        if (fields.Count == 0)
        {
            return "Truy van phai yeu cau it nhat mot truong.";
        }

        var unsupported = fields
            .Except(supportedFields, StringComparer.OrdinalIgnoreCase)
            .ToArray();

        return unsupported.Length > 0
            ? $"Truong khong ho tro: {string.Join(", ", unsupported)}."
            : null;
    }

    private static Dictionary<string, object?> ShapeOrder(
        OrderResponse order,
        IReadOnlyList<string> fields)
    {
        var result = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        foreach (var field in fields)
        {
            result[field] = field.ToLowerInvariant() switch
            {
                "id" => order.Id,
                "customername" => order.CustomerName,
                "menuitemid" => order.MenuItemId,
                "menuitemname" => order.MenuItemName,
                "quantity" => order.Quantity,
                "totalprice" => order.TotalPrice,
                "orderedat" => order.OrderedAt,
                "updatedat" => order.UpdatedAt,
                "status" => order.Status,
                "priority" => order.Priority,
                _ => null
            };
        }

        return result;
    }

    private static Dictionary<string, object?> ShapeMenuItem(
        MenuItemDto item,
        IReadOnlyList<string> fields)
    {
        var result = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        foreach (var field in fields)
        {
            result[field] = field.ToLowerInvariant() switch
            {
                "id" => item.Id,
                "name" => item.Name,
                "price" => item.Price,
                "isavailable" => item.IsAvailable,
                _ => null
            };
        }

        return result;
    }
}
