const log = document.getElementById('log');
const sse = new EventSource('/sse');

sse.addEventListener('progress', (event) => {
    const payload = JSON.parse(event.data);

    console.log(payload);

    const li = document.createElement('li');
    li.textContent = `Step ${payload.step}: ${payload.message}`;

    log.appendChild(li);
});

sse.addEventListener('done', () => {
    sse.close();
});
