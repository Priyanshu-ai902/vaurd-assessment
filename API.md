# API Specification

The Backend Service exposes a HTTP/JSON REST API at port `8080`.

---

## Endpoints

### 1. List Orders

Retrieves the latest state of all orders. Supports filtering, sorting, and cursor-based pagination.

- **Method**: `GET`
- **Path**: `/orders`
- **Query Parameters**:
  - `status` (string, optional): Filter by order status (`Received`, `Preparing`, `Complete`, `Cancelled`).
  - `sortBy` (string, optional): Sort orders by `lastUpdated` or `createdAt`. Default is `lastUpdated`.
  - `order` (string, optional): Sort direction. Options: `asc`, `desc`. Default is `desc`.
  - `limit` (integer, optional): Maximum number of orders to return (1-100). Default is `10`.
  - `cursor` (string, optional): Base64 cursor token returned in `nextCursor` of a previous request for pagination.

#### Example Request
```http
GET /orders?status=Preparing&limit=2&sortBy=lastUpdated&order=desc HTTP/1.1
Host: localhost:8080
```

#### Example Response (200 OK)
```json
{
  "orders": [
    {
      "orderId": "b18de81e-128a-40a2-9b2f-2d64a0e95c1c",
      "customerId": "cust-101",
      "restaurantId": "rest-dominos",
      "items": [
        {
          "itemId": "pizza",
          "qty": 2
        },
        {
          "itemId": "fries",
          "qty": 1
        }
      ],
      "status": "Preparing",
      "lastEventId": "e2cdcf53-b09b-449e-b9ef-7ff290940ad1",
      "lastUpdated": "2026-07-16T11:42:01.325Z",
      "createdAt": "2026-07-16T11:41:00.122Z",
      "version": 2,
      "isPlaceholder": false
    },
    {
      "orderId": "f781df0d-c011-4700-af15-513e87bb61c2",
      "customerId": "cust-103",
      "restaurantId": "rest-starbucks",
      "items": [
        {
          "itemId": "shake",
          "qty": 1
        }
      ],
      "status": "Preparing",
      "lastEventId": "9b19dfb2-9011-47a2-bb12-9c123490b411",
      "lastUpdated": "2026-07-16T11:40:15.522Z",
      "createdAt": "2026-07-16T11:40:15.522Z",
      "version": 1,
      "isPlaceholder": false
    }
  ],
  "nextCursor": "MjAyNi0wNy0xNlQxMTo0MDoxNS41MjJaLGY3ODFkZjBkLWMwMTEtNDcwMC1hZjE1LTUxM2U4N2JiNjFjMg=="
}
```

---

### 2. Get Single Order

Retrieves details of a single order by its ID.

- **Method**: `GET`
- **Path**: `/orders/{orderId}`
- **Path Parameters**:
  - `orderId` (string, mandatory): The unique order identifier (UUID).

#### Example Request
```http
GET /orders/b18de81e-128a-40a2-9b2f-2d64a0e95c1c HTTP/1.1
Host: localhost:8080
```

#### Example Response (200 OK)
```json
{
  "orderId": "b18de81e-128a-40a2-9b2f-2d64a0e95c1c",
  "customerId": "cust-101",
  "restaurantId": "rest-dominos",
  "items": [
    {
      "itemId": "pizza",
      "qty": 2
    },
    {
      "itemId": "fries",
      "qty": 1
    }
  ],
  "status": "Preparing",
  "lastEventId": "e2cdcf53-b09b-449e-b9ef-7ff290940ad1",
  "lastUpdated": "2026-07-16T11:42:01.325Z",
  "createdAt": "2026-07-16T11:41:00.122Z",
  "version": 2,
  "isPlaceholder": false
}
```

#### Example Response (404 Not Found)
If the requested order ID does not exist in the system:
```json
{
  "error": "Order not found"
}
```

---

### 3. Health Check

Verifies that the backend API server is up and responsive.

- **Method**: `GET`
- **Path**: `/healthz`

#### Example Request
```http
GET /healthz HTTP/1.1
Host: localhost:8080
```

#### Example Response (200 OK)
```json
{
  "status": "healthy"
}
```

---

## Standard Error Format

When client inputs are invalid (such as invalid query filters or sorting orders) or when resources are missing, the server responds with a matching client HTTP status code and a descriptive JSON body:

```json
{
  "error": "<descriptive-error-message>"
}
```

### Common HTTP Status Codes

- `200 OK`: Request succeeded.
- `400 Bad Request`: Client sent invalid query params (e.g. invalid `sortBy`, invalid `status`, or corrupt pagination cursor).
- `404 Not Found`: The specified order ID was not found.
- `500 Internal Server Error`: An unexpected database connection error or system crash.
