const ROUTE_NAMES = {
    "Red": "Red",
    "Blue": "Blue",
    "Brn": "Brown",
    "G": "Green",
    "Org": "Orange",
    "Pink": "Pink",
    "P": "Purple",
    "Y": "Yellow"
};


function getRouteName(route) {
    return ROUTE_NAMES[route] || route;
}


async function loadLiveData() {
    const response = await fetch("/api/live");
    const data = await response.json();

    let totalTrains = 0;
    let totalDelayed = 0;
    let totalApproaching = 0;

    const table = document.getElementById("live-table");

    table.innerHTML = "";

    for (const route of data) {

        const trains = Number(route.trains);
        const delayed = Number(route.delayed);
        const approaching = Number(route.approaching);

        totalTrains += trains;
        totalDelayed += delayed;
        totalApproaching += approaching;

        const status = delayed > 0
            ? `<span class="status status-delay">Delay Reported</span>`
            : `<span class="status status-normal">Normal</span>`;

        table.innerHTML += `
            <tr>
                <td class="route">
                    ${getRouteName(route.row_key)}
                </td>

                <td>${trains}</td>
                <td>${delayed}</td>
                <td>${approaching}</td>
                <td>${status}</td>
            </tr>
        `;
    }

    document.getElementById("live-trains").textContent =
        totalTrains.toLocaleString();

    document.getElementById("live-delayed").textContent =
        totalDelayed.toLocaleString();

    document.getElementById("approaching").textContent =
        totalApproaching.toLocaleString();

    if (data.length > 0) {

        const updated = data[0].updated_at;

        document.getElementById("updated").textContent =
            `CTA data updated: ${updated}`;
    }
}


async function loadHistoricalData() {
    const response = await fetch("/api/routes");
    const data = await response.json();

    let totalObservations = 0;
    let totalDelayed = 0;

    const table =
        document.getElementById("historical-table");

    table.innerHTML = "";

    for (const route of data) {

        const total = Number(route.total);
        const delayed = Number(route.delayed);
        const delayPct = Number(route.delay_pct);

        totalObservations += total;
        totalDelayed += delayed;

        table.innerHTML += `
            <tr>
                <td class="route">
                    ${getRouteName(route.row_key)}
                </td>

                <td>${total.toLocaleString()}</td>
                <td>${delayed.toLocaleString()}</td>

                <td>
                    ${delayPct.toFixed(2)}%
                </td>

                <td>
                    <div class="bar-container">
                        <div
                            class="bar"
                            style="width: ${Math.min(delayPct, 100)}%">
                        </div>
                    </div>
                </td>
            </tr>
        `;
    }

    const overallRate =
        totalObservations > 0
            ? (totalDelayed / totalObservations) * 100
            : 0;

    document.getElementById(
        "historical-observations"
    ).textContent =
        totalObservations.toLocaleString();

    document.getElementById(
        "historical-delayed"
    ).textContent =
        totalDelayed.toLocaleString();

    document.getElementById(
        "historical-delay-rate"
    ).textContent =
        `${overallRate.toFixed(2)}%`;
}


async function loadStationData() {
    const response = await fetch("/api/stations");
    const data = await response.json();

    const table =
        document.getElementById("station-table");

    table.innerHTML = "";

    // highest delay rate first
    data.sort(
        (a, b) =>
            Number(b.delay_pct) - Number(a.delay_pct)
    );

    // show top 10 stations
    for (const station of data.slice(0, 10)) {

        table.innerHTML += `
            <tr>
                <td>${station.name}</td>

                <td>
                    ${Number(station.total).toLocaleString()}
                </td>

                <td>
                    ${Number(station.delayed).toLocaleString()}
                </td>

                <td>
                    ${Number(station.delay_pct).toFixed(2)}%
                </td>
            </tr>
        `;
    }
}


async function loadActivityData() {
    const response = await fetch("/api/activity");
    const data = await response.json();

    const table =
        document.getElementById("activity-table");

    table.innerHTML = "";

    for (const route of data) {

        table.innerHTML += `
            <tr>
                <td class="route">
                    ${getRouteName(route.row_key)}
                </td>

                <td>
                    ${Number(route.total).toLocaleString()}
                </td>

                <td>
                    ${Number(route.unique_trains).toLocaleString()}
                </td>
            </tr>
        `;
    }
}


async function loadDashboard() {
    await Promise.all([
        loadLiveData(),
        loadHistoricalData(),
        loadStationData(),
        loadActivityData()
    ]);
}


// init load
loadDashboard();


// speed layer refresh every 10s
setInterval(loadLiveData, 10000);