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
