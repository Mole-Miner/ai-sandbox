const sendBtn = document.getElementById('sendBtn');
const cancelBtn = document.getElementById('cancelBtn');

sendBtn.addEventListener('click', startStream);
cancelBtn.addEventListener('click', cancelStream);

let abortController = null;

function cancelStream() {
    if (abortController) {
        abortController.abort();
        document.getElementById('metrics').textContent += ' [ABORTED]';
    }
}

async function startStream() {
    const output = document.getElementById('output');
    const metrics = document.getElementById('metrics');

    output.textContent = '';
    sendBtn.disabled = true;
    cancelBtn.disabled = false;
    abortController = new AbortController();

    const tStart = performance.now();
    const itls = [];

    let tFirstToken;
    let tLastToken;
    let chunkCount = 0;

    try {
        const prompt = document.getElementById('prompt').value;
        const provider = document.getElementById('provider').value;
        const body = JSON.stringify({ prompt, provider });

        const res = await fetch('/sse', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body,
            signal: abortController.signal
        });

        const textStream = res.body.pipeThrough(new TextDecoderStream());
        let buffer = '';

        for await (const chunk of textStream) {
            buffer += chunk;

            const frames = buffer.split("\n\n");

            buffer = frames.pop();

            for (const frame of frames) {
                if (!frame.startsWith('data: ')) {
                    continue;
                }

                const payload = frame.slice(6);

                if ("[DONE]" === payload) {
                    break;
                }

                const now = performance.now();
                chunkCount++;

                if (tFirstToken) {
                    const itl = now - tLastToken;

                    itls.push(itl);
                    console.log(`[Chunk ${chunkCount}] ITL: ${itl.toFixed(1)} ms`);
                } else {
                    tFirstToken = now - tStart;
                    console.log(`[TTFT] ${tFirstToken.toFixed(1)} ms`);
                }

                tLastToken = now;

                const { token } = JSON.parse(payload);

                output.textContent += token;

                const avgItl = itls.length
                    ? (itls.reduce((a, b) => a + b, 0) / itls.length).toFixed(1)
                    : "-";

                metrics.textContent = `Status: Streaming | TTFT: ${tFirstToken.toFixed(1)}ms | Avg ITL: ${avgItl}ms | Chunks: ${chunkCount}`; 
            }
        }

        metrics.textContent = metrics.textContent.replace("Streaming", "Done");
    } catch (err) {
        if ("AbortError" !== err.name) {
            console.error(err);
        }
    } finally {
        sendBtn.disabled = false;
        cancelBtn.disabled = true;
        abortController = null;
    }
}
