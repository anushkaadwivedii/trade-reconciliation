const connection = document.getElementById("connection");
function render(id, rows) {
  const body = document.getElementById(id);
  body.replaceChildren();
  for (const values of rows) {
    const row = document.createElement("tr");
    for (const value of values) {
      const cell = document.createElement("td");
      cell.textContent = String(value);
      row.append(cell);
    }
    body.append(row);
  }
  if (!rows.length) {
    const row = document.createElement("tr");
    const cell = document.createElement("td");
    cell.textContent = "No records yet";
    cell.colSpan = id === "positions" ? 7 : 5;
    row.append(cell);
    body.append(row);
  }
}
const stream = new EventSource("/stream");
stream.onmessage = event => {
  const data = JSON.parse(event.data);
  render("positions", data.positions.map(p =>
    [p.account, p.symbol, p.currency, p.netQuantity, p.averagePrice, p.realizedPnl, p.unrealizedPnl]));
  render("breaks", data.breaks.map(b => [b.tradeRef, b.source, b.type, b.details, b.status]));
  connection.textContent = "Live";
};
stream.onerror = () => { connection.textContent = "Reconnecting…"; };
