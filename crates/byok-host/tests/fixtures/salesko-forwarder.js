export default {
  async fetch(request, env) {
    try {
      return await env.NATIVE.fetch(request);
    } catch {
      return new Response("Host unavailable", { status: 502 });
    }
  },
};
