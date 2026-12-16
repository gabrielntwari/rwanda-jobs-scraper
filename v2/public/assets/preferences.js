(() => {
  const all = document.querySelector('input[name="all_types"]');
  if (!all) return;
  const types = Array.from(all.form.querySelectorAll('input[name="types"]'));
  const sync = () => { all.checked = types.every(box => box.checked); };
  all.addEventListener('change', () => {
    types.forEach(box => { box.checked = all.checked; });
  });
  types.forEach(box => box.addEventListener('change', sync));
  sync();
  all.form.querySelectorAll('[data-field]').forEach(box => {
    const field = document.getElementById(box.dataset.field);
    const example = field.placeholder;
    function update() {
      box.checked = !field.value.trim();
      field.placeholder = box.checked ? 'All' : example;
    }
    box.addEventListener('change', () => {
      if (box.checked) {
        field.value = '';
        update();
      } else {
        field.placeholder = example;
        field.focus();
      }
    });
    field.addEventListener('input', update);
    field.addEventListener('blur', update);
    update();
  });
})();
(() => {
  const button = document.getElementById('enable-push');
  if (!button) return;
  const report = document.getElementById('push-report');
  if (!('serviceWorker' in navigator && 'PushManager' in window && 'Notification' in window)) {
    button.disabled = true;
    report.textContent = 'Use a browser that supports Web Push. On iPhone, add this page to your Home Screen first.';
    return;
  }
  button.onclick = async () => {
    button.disabled = true;
    try {
      if (await Notification.requestPermission() !== 'granted') {
        report.textContent = 'Allow notifications in your browser settings to continue.';
        return;
      }
      const reg = await navigator.serviceWorker.register('/alerts-worker.js',{scope:'/alerts'});
      for(let i=0; !reg.active && i<50; i++) await new Promise(resolve=>setTimeout(resolve,100));
      const key = button.dataset.key.replace(/-/g,'+').replace(/_/g,'/');
      const bytes = Uint8Array.from(atob(key),c=>c.charCodeAt(0));
      const sub = await reg.pushManager.getSubscription() ||
          await reg.pushManager.subscribe({userVisibleOnly:true,applicationServerKey:bytes});
      const data = new FormData(button.form);
      data.set('action','push');
      data.set('subscription',JSON.stringify(sub));
      const response = await fetch('/alerts',{method:'POST',body:data});
      if (!response.ok) throw Error('Subscription unavailable');
      location.assign('/alerts');
    } catch {
      report.textContent = 'Could not connect this browser. Check permission and disconnect any other RwandaJobs account using this browser.';
    } finally {
      button.disabled = false;
    }
  };
})();

const reveal = document.getElementById('show-password');
if (reveal) {
  reveal.parentElement.hidden = false;
  reveal.addEventListener('change', () => {
    for (const input of reveal.form.querySelectorAll('[name=password], [name=confirm_password]')) {
      input.type = reveal.checked ? 'text' : 'password';
    }
  });
}
(() => {
 let draft;
 try{draft=JSON.parse(sessionStorage.getItem("rj:draft")||"null")}catch{}
 if(!draft)return;
 const field=document.getElementById('keywords');
 if(!field)return;
 const use=document.createElement('button');
 use.type="button";use.className="draft";use.textContent="Use my search as alert preferences";
 field.form.prepend(use);
 use.onclick=()=>{
  for(const name of ["keywords","locations","sectors"]){
   const input=document.getElementById(name);input.value=draft[name]||"";
   input.dispatchEvent(new Event('input'));
  }
  const boxes=Array.from(field.form.querySelectorAll('[name=types]'));
  boxes.forEach(b=>b.checked=!draft.types||draft.types===b.value);
  boxes[0]?.dispatchEvent(new Event('change'));
  sessionStorage.removeItem('rj:draft');use.remove();
  field.focus();
 };
})();
if (new URLSearchParams(location.search).has('employers')) {
  const form = document.getElementById('employers');
  const tabs = document.querySelector('nav.switch');
  const banner = document.querySelector('.banner');
  if (banner) {
    document.title = 'Submit a vacancy | RwandaJobs';
    banner.querySelector('small').textContent = 'RWANDAJOBS / EMPLOYERS';
    banner.querySelector('h1').textContent = 'Submit a vacancy';
    banner.querySelector('p').textContent = form
      ? 'Add your vacancy and official application link. We review each listing before publication.'
      : 'Use a verified RwandaJobs account to post a vacancy. We review every submission before publication.';
  }
  if (tabs) {
    for (const link of tabs.querySelectorAll('a')) {
      const url = new URL(link.href);
      url.searchParams.set('employers','');
      link.href = url.href;
    }
    const login = !!document.querySelector('button[value="login"]');
    const heading = document.querySelector('nav.switch + h2');
    if (heading) {
      heading.textContent = login ? 'Employer sign in' : 'Register to post a vacancy';
      heading.nextElementSibling.textContent = login
        ? 'Sign in with your existing RwandaJobs account to continue to the vacancy form.'
        : 'Already have a RwandaJobs account? Choose Sign in above. New users will verify their email first.';
    }
  }
  if (form) form.open = true;
}
